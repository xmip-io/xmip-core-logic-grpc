#![forbid(unsafe_code)]

//! The gRPC logic technology — a technology of `xmip-core-logic`.
//!
//! The path `/package.Service/Method` names the operation; the body is a
//! length-prefixed message — one byte compressed flag, four bytes big-endian
//! length, the protobuf bytes — and that message is the arguments. A result
//! goes back as one frame with `grpc-status: 0` in the trailers; a fault as a
//! non-zero `grpc-status` and a `grpc-message`, in the trailers too.
//! Metadata travels as headers both ways. Unary calls only: a stream of
//! messages is a stream of invocations, and that is the transport's to
//! deliver one at a time.
//!
//! gRPC rides HTTP/2, which `net::http2` speaks and the `http` transport
//! agrees per connection (ADR-0043, amended 2026-09-25): the message on a
//! stream of its own, `content-type: application/grpc`, the status in the
//! trailing header block. This technology frames and names; the
//! connection stays the transport's, and the tests call a method across a
//! loopback HTTP/2 connection to show the two fit.

use contract::ContractId;
use logic::{
    Arrival, Fault, Header, Invocation, Logic, LogicError, OperationName, Outcome, Reply, Request,
};
use net::grpc;
use stream::{BaseStream, XmipStream};
use xcore::XmipStreamId;

const CONTENT_TYPE: &str = grpc::CONTENT_TYPE;
const ARGUMENTS: &str = codec::mime::PROTOBUF;

/// The gRPC technology.
#[derive(Debug)]
pub struct Grpc;

/// The first message in a length-prefixed body, and whether it was flagged
/// compressed: `net::grpc`'s, the one framing in the estate.
fn unframe(body: &[u8]) -> Result<(&[u8], bool), LogicError> {
    grpc::unframe(body).map_err(|failed| LogicError::new(failed.message))
}

fn frame(message: &[u8]) -> Result<Vec<u8>, LogicError> {
    grpc::frame(message).map_err(|failed| LogicError::new(failed.message))
}

/// `/package.Service/Method` into its two names.
fn name_of(target: &str) -> Result<OperationName, LogicError> {
    let path = target
        .split_once('?')
        .map_or(target, |(path, _)| path)
        .trim_start_matches('/');
    match path.split_once('/') {
        Some((service, method))
            if !service.is_empty() && !method.is_empty() && !method.contains('/') =>
        {
            Ok(OperationName::new(service, method))
        }
        _ => Err(LogicError::new(format!(
            "{target:?} is not /package.Service/Method"
        ))),
    }
}

/// The fields gRPC itself writes, which are never an operation's metadata.
const PROTOCOL: [&str; 4] = ["content-type", "te", "grpc-status", "grpc-message"];

fn metadata(headers: &[Header]) -> Vec<Header> {
    headers
        .iter()
        .filter(|h| {
            !h.name.starts_with(':')
                && !PROTOCOL
                    .iter()
                    .any(|protocol| h.name.eq_ignore_ascii_case(protocol))
        })
        .cloned()
        .collect()
}

fn status_code(fault: &Fault) -> String {
    grpc::code(&fault.code).to_string()
}

impl Logic for Grpc {
    fn technology(&self) -> &'static str {
        "grpc"
    }

    fn invocation(&self, arrival: &Arrival<'_>) -> Result<Invocation, LogicError> {
        let operation = name_of(arrival.target)?;
        let (message, compressed) = unframe(arrival.body.load()?)?;
        let mut parameters = metadata(arrival.headers);
        if compressed {
            // The bytes are passed through with the fact recorded; decoding is
            // the message representation's concern, not the method's.
            parameters.push(Header::new("grpc-compressed", "true"));
        }
        Ok(Invocation {
            operation,
            arguments: XmipStream::of(
                arrival.id,
                None,
                BaseStream::new(message.to_vec(), Some(ARGUMENTS.into()))
                    .with_context_of(arrival.body),
            ),
            parameters,
            contract: Some(ContractId("protobuf".to_string())),
        })
    }

    fn reply(&self, _invocation: &Invocation, outcome: &Outcome) -> Result<Reply, LogicError> {
        let headers = vec![
            Header::new(":status", "200"),
            Header::new("content-type", CONTENT_TYPE),
        ];
        Ok(match outcome {
            Outcome::Result(result) => Reply {
                headers,
                body: BaseStream::new(frame(result.load()?)?, Some(CONTENT_TYPE.into())),
                trailers: vec![Header::new("grpc-status", "0")],
            },
            Outcome::Fault(fault) => Reply {
                headers,
                body: BaseStream::new(Vec::new(), Some(CONTENT_TYPE.into())),
                trailers: vec![
                    Header::new(grpc::STATUS, status_code(fault)),
                    Header::new("grpc-message", fault.message.clone()),
                ],
            },
        })
    }

    fn request(&self, invocation: &Invocation) -> Result<Request, LogicError> {
        let mut headers = vec![
            Header::new("content-type", CONTENT_TYPE),
            Header::new("te", "trailers"),
        ];
        headers.extend(metadata(&invocation.parameters));
        Ok(Request {
            target: format!(
                "/{}/{}",
                invocation.operation.service, invocation.operation.name
            ),
            method: "POST".to_string(),
            headers,
            body: BaseStream::new(
                frame(invocation.arguments.load()?)?,
                Some(CONTENT_TYPE.into()),
            ),
        })
    }

    fn outcome(
        &self,
        _invocation: &Invocation,
        reply: &Reply,
        id: XmipStreamId,
    ) -> Result<Outcome, LogicError> {
        // The trailers first; a reply with no body may carry its status in
        // its only header block, which gRPC calls Trailers-Only.
        let field = |name: &str| {
            reply
                .trailers
                .iter()
                .chain(&reply.headers)
                .find(|h| h.name.eq_ignore_ascii_case(name))
                .map(|h| h.value.as_str())
        };
        let status = field("grpc-status").unwrap_or("0");
        if status != "0" {
            return Ok(Outcome::Fault(Fault {
                code: status.to_string(),
                message: field("grpc-message").unwrap_or_default().to_string(),
            }));
        }
        let (message, _) = unframe(reply.body.load()?)?;
        Ok(Outcome::Result(XmipStream::new(
            id,
            message.to_vec(),
            Some(ARGUMENTS.into()),
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ID: XmipStreamId = XmipStreamId::new(1);

    const HELD: &str = "a Stream in memory should be held";
    const INVOKED: &str = "an arrival should name its operation";
    const REPLIED: &str = "an outcome should be written back";
    const REQUESTED: &str = "an invocation should be written as a request";
    const ANSWERED: &str = "an answer should be read";
    const FRAMED: &str = "a short message should be framed";
    const TIMED: &str = "a read timeout should be set";

    fn base(bytes: &[u8]) -> BaseStream {
        BaseStream::new(bytes.to_vec(), Some(CONTENT_TYPE.into()))
    }

    fn stream(bytes: &[u8]) -> XmipStream {
        XmipStream::of(ID, None, base(bytes))
    }

    fn headers(fields: &[(String, String)]) -> Vec<Header> {
        fields
            .iter()
            .map(|(name, value)| Header::new(name.clone(), value.clone()))
            .collect()
    }

    /// The Receive side, as a transport plays it: the request off an
    /// HTTP/2 stream as an arrival, `GetOrder` answered with its argument
    /// reversed and every other method unimplemented, and the reply as
    /// the answer on the same stream.
    fn served(request: &net::http::Request) -> net::http::Response {
        assert_eq!(
            request.header_value(codec::header::CONTENT_TYPE),
            Some(CONTENT_TYPE)
        );
        assert_eq!(request.header_value("te"), Some("trailers"));
        let fields = headers(&request.headers);
        let body = base(&request.body);
        let arrival = Arrival {
            id: ID,
            target: &request.path,
            method: &request.method,
            headers: &fields,
            body: &body,
        };
        let invocation = Grpc.invocation(&arrival).expect(INVOKED);
        let outcome = if invocation.operation.name == "GetOrder" {
            let mut bytes = invocation.arguments.load().expect(HELD).to_vec();
            bytes.reverse();
            Outcome::Result(stream(&bytes))
        } else {
            Outcome::Fault(Fault {
                code: "UNIMPLEMENTED".into(),
                message: "no such method".into(),
            })
        };
        let reply = Grpc.reply(&invocation, &outcome).expect(REPLIED);
        let status = reply
            .headers
            .iter()
            .find(|h| h.name == ":status")
            .map_or(200, |h| {
                h.value.parse().expect("the status should be a number")
            });
        let mut answer = net::http::Response::new(status).body(reply.body.load().expect(HELD));
        for header in reply.headers.iter().filter(|h| !h.name.starts_with(':')) {
            answer = answer.header(&header.name, &header.value);
        }
        for trailer in &reply.trailers {
            answer = answer.trailer(&trailer.name, &trailer.value);
        }
        answer
    }

    /// The Send side: `method` invoked, its request sent on a stream of
    /// the connection, and the answer read back as its outcome.
    fn call(
        client: &mut net::http2::Client<std::net::TcpStream>,
        authority: &str,
        method: &str,
    ) -> (net::http::Response, Outcome) {
        let invocation = Invocation {
            operation: OperationName::new("orders.OrderService", method),
            arguments: stream(b"\x08\x2a"),
            parameters: vec![Header::new("x-request-id", "7")],
            contract: None,
        };
        let request = Grpc.request(&invocation).expect(REQUESTED);
        let mut sent = net::http::Request::new(&request.method, request.target.clone())
            .header(codec::header::HOST, authority)
            .body(request.body.load().expect(HELD));
        for header in &request.headers {
            sent = sent.header(&header.name, &header.value);
        }
        let answer = client.send(&sent).expect("the request should be answered");
        let reply = Reply {
            headers: headers(&answer.headers),
            body: base(&answer.body),
            trailers: headers(&answer.trailers),
        };
        let outcome = Grpc.outcome(&invocation, &reply, ID).expect(ANSWERED);
        (answer, outcome)
    }

    #[test]
    fn a_method_is_called_across_a_loopback_http_2_connection() {
        let wait = Some(std::time::Duration::from_secs(10));
        let listener =
            std::net::TcpListener::bind("127.0.0.1:0").expect("a loopback port should bind");
        let authority = listener
            .local_addr()
            .expect("a bound listener should have an address")
            .to_string();
        let far = std::thread::spawn(move || {
            let (socket, _) = listener
                .accept()
                .expect("the connection should be accepted");
            socket.set_read_timeout(wait).expect(TIMED);
            net::http2::serve(socket, Box::new(|| 0), served)
                .expect("the connection should be served")
        });
        let socket =
            std::net::TcpStream::connect(&authority).expect("the listener should be reached");
        socket.set_read_timeout(wait).expect(TIMED);
        let mut client = net::http2::Client::handshake(socket, "http", Box::new(|| 0))
            .expect("the HTTP/2 handshake should complete");

        let (answer, outcome) = call(&mut client, &authority, "GetOrder");
        assert_eq!(
            answer.header_value(codec::header::CONTENT_TYPE),
            Some(CONTENT_TYPE)
        );
        assert_eq!(answer.trailer_value("grpc-status"), Some("0"));
        assert_eq!(answer.header_value("grpc-status"), None);
        assert_eq!(answer.body, [0, 0, 0, 0, 2, 0x2a, 0x08]);
        match outcome {
            Outcome::Result(result) => assert_eq!(result.load().expect(HELD), b"\x2a\x08"),
            Outcome::Fault(fault) => panic!("unexpected {fault:?}"),
        }

        let (answer, outcome) = call(&mut client, &authority, "CancelOrder");
        assert_eq!(answer.trailer_value("grpc-status"), Some("12"));
        match outcome {
            Outcome::Fault(fault) => assert_eq!(
                (fault.code.as_str(), fault.message.as_str()),
                ("12", "no such method")
            ),
            Outcome::Result(_) => panic!("expected UNIMPLEMENTED"),
        }
        client.close();
        let streams = far.join().expect("the serving thread should not panic");
        assert_eq!(streams, 2);
    }

    #[test]
    fn a_path_and_a_frame_become_the_operation_and_its_message() {
        let body = base(&frame(b"\x0a\x01X").expect(FRAMED));
        let headers = vec![
            Header::new("x-request-id", "7"),
            Header::new("te", "trailers"),
        ];
        let arrival = Arrival {
            id: ID,
            target: "/orders.OrderService/PlaceOrder",
            method: "POST",
            headers: &headers,
            body: &body,
        };
        let invocation = Grpc.invocation(&arrival).expect(INVOKED);
        assert_eq!(
            invocation.operation,
            OperationName::new("orders.OrderService", "PlaceOrder")
        );
        assert_eq!(invocation.arguments.load().expect(HELD), b"\x0a\x01X");
        assert_eq!(
            invocation.parameters,
            vec![Header::new("x-request-id", "7")]
        );
        let short = base(b"\x00\x00");
        let arrival = Arrival {
            id: ID,
            target: "/orders.OrderService/PlaceOrder",
            method: "POST",
            headers: &[],
            body: &short,
        };
        assert!(Grpc.invocation(&arrival).is_err());
        let bad = Arrival {
            id: ID,
            target: "/orders",
            method: "POST",
            headers: &[],
            body: &body,
        };
        assert!(Grpc.invocation(&bad).is_err());
    }

    #[test]
    fn a_result_is_a_frame_with_status_zero_and_a_fault_is_a_status_with_a_message() {
        let invocation = Invocation {
            operation: OperationName::new("orders.OrderService", "PlaceOrder"),
            arguments: stream(b""),
            parameters: vec![],
            contract: None,
        };
        let ok = Grpc
            .reply(&invocation, &Outcome::Result(stream(b"\x10\x2a")))
            .expect(REPLIED);
        assert_eq!(ok.trailers, [Header::new("grpc-status", "0")]);
        assert!(!ok.headers.iter().any(|h| h.name.starts_with("grpc-")));
        assert_eq!(ok.body.load().expect(HELD), b"\x00\x00\x00\x00\x02\x10\x2a");
        let fault = Fault {
            code: "NOT_FOUND".into(),
            message: "no such order".into(),
        };
        let refused = Grpc
            .reply(&invocation, &Outcome::Fault(fault))
            .expect(REPLIED);
        assert!(refused.trailers.contains(&Header::new("grpc-status", "5")));
        assert!(refused.body.is_empty());
    }

    #[test]
    fn a_request_frames_and_an_outcome_reads_the_trailers() {
        let invocation = Invocation {
            operation: OperationName::new("orders.OrderService", "GetOrder"),
            arguments: stream(b"\x08\x2a"),
            parameters: vec![Header::new("authorization", "Bearer t")],
            contract: None,
        };
        let request = Grpc.request(&invocation).expect(REQUESTED);
        assert_eq!(request.target, "/orders.OrderService/GetOrder");
        assert!(
            request
                .headers
                .contains(&Header::new("authorization", "Bearer t"))
        );
        assert_eq!(request.body.load().expect(HELD)[..5], [0, 0, 0, 0, 2]);
        let answered = Reply {
            trailers: vec![Header::new("grpc-status", "0")],
            headers: vec![Header::new(":status", "200")],
            body: base(&frame(b"\x10\x01").expect(FRAMED)),
        };
        match Grpc.outcome(&invocation, &answered, ID).expect(ANSWERED) {
            Outcome::Result(result) => assert_eq!(result.load().expect(HELD), b"\x10\x01"),
            Outcome::Fault(fault) => panic!("unexpected {fault:?}"),
        }
        // Trailers-Only: no body, the status in the one header block.
        let refused = Reply {
            trailers: Vec::new(),
            headers: vec![
                Header::new("grpc-status", "5"),
                Header::new("grpc-message", "no such order"),
            ],
            body: base(b""),
        };
        match Grpc.outcome(&invocation, &refused, ID).expect(ANSWERED) {
            Outcome::Fault(fault) => assert_eq!(
                fault,
                Fault {
                    code: "5".into(),
                    message: "no such order".into()
                }
            ),
            Outcome::Result(_) => panic!("expected a fault"),
        }
    }
}
