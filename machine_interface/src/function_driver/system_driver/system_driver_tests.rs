use crate::{
    function_driver::{
        system_driver::{convert_to_references, SystemFunction},
        test_queue::TestQueue,
        ComputeResource, WorkToDo,
    },
    machine_config::EngineType,
    DataSet, Position,
};
use memory::context::{read_only::ReadOnlyContext, ContextDataItem, ContextDataSet, ContextTrait};
use std::process::{Child, Command};

struct HttpServer {
    proc_child: Child,
}

impl HttpServer {
    fn start(port: u16) -> Self {
        let mut py_server_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        py_server_path.pop();
        py_server_path.push("machine_interface/tests/python/server.py");

        let proc_child = Command::new("python3")
            .arg(py_server_path)
            .arg(format!("{}", port))
            .stdout(std::process::Stdio::null())
            .spawn()
            .expect("Failed to start python script");

        // TODO: poll the server to figure out if we're started
        std::thread::sleep(std::time::Duration::from_secs(1));

        HttpServer { proc_child }
    }
}

impl Drop for HttpServer {
    fn drop(&mut self) {
        println!("Stopping the python server...");
        let _ = self.proc_child.kill();
        let _ = self.proc_child.wait();
    }
}

fn read_status(response_buffer: &[u8]) -> String {
    // find first '\n'
    let status_end = response_buffer
        .iter()
        .position(|character| *character == b'\n')
        .unwrap_or(response_buffer.len());
    std::str::from_utf8(&response_buffer[0..status_end])
        .expect("request has not valid string status line")
        .to_string()
}

fn get_http(
    engine_type: EngineType,
    drv_init: ComputeResource,
    uri: String,
    expected_body_size: usize,
) {
    let queue = TestQueue::new();
    engine_type
        .start_engine(drv_init, queue.clone())
        .expect("Should be able to get engine");

    let request = format!("GET {} HTTP/1.1", uri).as_bytes().to_vec();
    let request_length = request.len();
    let mut input_context = ReadOnlyContext::from_boxed(request.into_boxed_slice()).unwrap();
    input_context.content.push(Some(ContextDataSet {
        items: vec![ContextDataItem {
            ident: "".to_string(),
            data: Position {
                offset: 0,
                size: request_length,
            },
            key: 0,
        }],
        total_size: request_length,
    }));

    let input_sets =
        convert_to_references(SystemFunction::HTTP, DataSet::from_context(input_context))
            .unwrap()
            .into_iter()
            .map(DataSet::from_items)
            .collect();

    // let recorder = Recorder::new(zero_id(), Instant::now());

    let promise = queue.enqueu(WorkToDo::SetsToResolve { input_sets });
    let result_sets = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(promise)
        .expect("Engine should return without error")
        .get_data_items();

    assert_eq!(2, result_sets.len());
    let header_set = &result_sets[0];
    assert_eq!(1, header_set.len());
    let status_item = header_set[0].local_ref().unwrap();
    let mut response_buffer = vec![0u8; status_item.pos.size];
    status_item
        .ctx
        .read(status_item.pos.offset, &mut response_buffer)
        .expect("Should be able to read status");
    let status = read_status(&response_buffer);
    assert_eq!("HTTP/1.1 200 OK", status);

    // check body
    let body_set = &result_sets[1];
    assert_eq!(1, body_set.len());
    let body_item = body_set[0].local_ref().unwrap();
    // debug!("expected_body_len: {}", expected_body_len);
    assert_eq!(expected_body_size, body_item.pos.size);
}

fn post_http(engine_type: EngineType, drv_init: ComputeResource, port: u16) {
    let queue = TestQueue::new();
    engine_type
        .start_engine(drv_init, queue.clone())
        .expect("Should be able to get engine");

    let request = format!(
        r#"POST http://127.0.0.1:{}/post HTTP/1.1
Content-Type: text/plain

Lorem ipsum dolor sit amet, consetetur sadipscing elitr,
sed diam nonumy eirmod tempor invidunt ut labore et dolore
magna aliquyam erat, sed diam voluptua. At vero eos et
accusam et justo duo dolores et ea rebum. Stet clita kasd
gubergren, no sea takimata sanctus est Lorem ipsum dolor
sit amet. Lorem ipsum dolor sit amet, consetetur sadipscing
elitr, sed diam nonumy eirmod tempor invidunt ut labore et
dolore magna aliquyam erat, sed diam voluptua."#,
        port
    )
    .as_bytes()
    .to_vec();
    let request_length = request.len();
    let mut input_context = ReadOnlyContext::from_boxed(request.into_boxed_slice()).unwrap();
    input_context.content.push(Some(ContextDataSet {
        items: vec![ContextDataItem {
            ident: "".to_string(),
            data: Position {
                offset: 0,
                size: request_length,
            },
            key: 0,
        }],
        total_size: request_length,
    }));

    let input_sets =
        convert_to_references(SystemFunction::HTTP, DataSet::from_context(input_context))
            .unwrap()
            .into_iter()
            .map(DataSet::from_items)
            .collect();

    // let recorder = Recorder::new(zero_id(), Instant::now());

    let promise = queue.enqueu(WorkToDo::SetsToResolve { input_sets });
    let result_sets = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(promise)
        .expect("Engine should not fail")
        .get_data_items();

    assert_eq!(2, result_sets.len());
    let header_set = &result_sets[0];
    assert_eq!(1, header_set.len());
    let header_item = header_set[0].local_ref().unwrap();
    let mut header_buffer = vec![0; header_item.pos.size];
    header_item
        .ctx
        .read(header_item.pos.offset, &mut header_buffer)
        .expect("Should be able to read status");
    let status = read_status(&header_buffer);
    assert_eq!("HTTP/1.1 200 OK", status);
}

macro_rules! driverTests {
    ($name : ident; $engine_type : expr ; $drv_init : expr ) => {
        #[test_log::test]
        fn test_http_get() {
            let port = 9000;
            let _server = super::HttpServer::start(port);
            super::get_http(
                $engine_type,
                $drv_init,
                format!("http://127.0.0.1:{}/get", port),
                6,
            );
        }

        #[test_log::test]
        fn test_http_get_large() {
            let port = 9001;
            let _server = super::HttpServer::start(port);
            super::get_http(
                $engine_type,
                $drv_init,
                format!("http://127.0.0.1:{}/get_large", port),
                8192,
            );
        }

        #[test_log::test]
        fn test_http_post() {
            let port = 9002;
            let _server = super::HttpServer::start(port);
            super::post_http($engine_type, $drv_init, port);
        }
    };
}

mod reqwest_io {
    use crate::function_driver::ComputeResource;
    use crate::machine_config::EngineType;
    // use memory::context::malloc::MallocMemoryDomain as domain;
    // use memory::context::mmap::MmapMemoryDomain as domain;
    driverTests!(reqwest_io; EngineType::System; ComputeResource::CPU(1));
}

#[cfg(feature = "kvm")]
mod kvm_body_domain {
    use crate::{function_driver::system_driver::reqwest::http_request, Position};
    use dandelion_commons::{DandelionError, DandelionResult, DomainError};
    use memory::context::{
        kvm::{KvmMemoryDomain, PageType, PAGE_SIZE},
        read_only::ReadOnlyContext,
        transfer_memory, Context, ContextTrait, ContextType, MemoryDomain, MemoryResource,
    };
    use std::sync::Arc;

    const PATTERN_SIZE: usize = 100_003;

    fn fetch_pattern(port: u16, domain: &dyn MemoryDomain) -> DandelionResult<Arc<Context>> {
        let request = format!("GET http://127.0.0.1:{}/get_pattern HTTP/1.1", port).into_bytes();
        let request_size = request.len();
        let request_context =
            Arc::new(ReadOnlyContext::from_boxed(request.into_boxed_slice()).unwrap());
        let mut contexts = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(http_request(
                &reqwest::Client::new(),
                Position {
                    offset: 0,
                    size: request_size,
                },
                request_context,
                Some(domain),
            ))?;
        Ok(contexts.pop().unwrap())
    }

    fn expected_pattern() -> Vec<u8> {
        (0..PATTERN_SIZE).map(|i| (i % 251) as u8).collect()
    }

    #[test_log::test]
    fn test_http_body_in_kvm_domain() {
        let port = 9003;
        let _server = super::HttpServer::start(port);
        let domain = KvmMemoryDomain::init(MemoryResource::Anonymous { size: 16 << 20 }).unwrap();
        let body = &fetch_pattern(port, domain.as_ref()).unwrap();

        let expected = expected_pattern();
        assert!(matches!(body.context, ContextType::Kvm(_)));
        assert_eq!(PATTERN_SIZE, body.size());
        let mut read_back = vec![0u8; PATTERN_SIZE];
        body.read(0, &mut read_back).unwrap();
        assert_eq!(expected, read_back);

        // full pages are remapped into the function context, the tail is copied
        let mut function_context = domain.acquire_context(1 << 20).unwrap();
        let destination_offset = 4 * PAGE_SIZE;
        transfer_memory(
            &mut function_context,
            body,
            destination_offset,
            0,
            PATTERN_SIZE,
        )
        .unwrap();
        let ContextType::Kvm(kvm_context) = &function_context.context else {
            panic!("Should get a kvm context");
        };
        let remapped_pages = kvm_context
            .overlay
            .values()
            .filter(|(page_type, _)| matches!(page_type, PageType::CoW))
            .count();
        assert_eq!(PATTERN_SIZE / PAGE_SIZE, remapped_pages);
        let mut read_back = vec![0u8; PATTERN_SIZE];
        function_context
            .read(destination_offset, &mut read_back)
            .unwrap();
        assert_eq!(expected, read_back);
    }

    #[test_log::test]
    fn test_http_body_fails_when_domain_is_full() {
        let port = 9004;
        let _server = super::HttpServer::start(port);
        let domain = KvmMemoryDomain::init(MemoryResource::Anonymous { size: 2 << 20 }).unwrap();
        // leave 10 free pages, fewer than the body needs
        let mut filler = domain.acquire_context(2 << 20).unwrap();
        filler.write(0, &vec![0u8; (511 - 10) * PAGE_SIZE]).unwrap();

        assert!(matches!(
            fetch_pattern(port, domain.as_ref()).err().unwrap().error,
            DandelionError::DomainError(DomainError::ReachedCapacity)
        ));
    }
}

mod http_retry {
    use crate::{function_driver::system_driver::reqwest::http_request, Position};
    use dandelion_commons::{DandelionError, DandelionResult};
    use memory::context::{read_only::ReadOnlyContext, ContextTrait};
    use std::{
        io::{Read, Write},
        net::TcpListener,
        thread,
    };

    const BODY: &[u8] = b"0123456789";
    const FULL: &[u8] =
        b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n0123456789";
    const SHORT: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n012";

    /// Answers one connection with each of `responses`, then sends `method` to the server and
    /// returns the body and the number of connections that were answered.
    fn request(
        port: u16,
        method: &str,
        responses: &[&'static [u8]],
    ) -> (DandelionResult<Vec<u8>>, usize) {
        let listener = TcpListener::bind(("127.0.0.1", port)).unwrap();
        let responses = responses.to_vec();
        let server = thread::spawn(move || {
            let mut answered = 0;
            for response in responses {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = [0u8; 4096];
                let _ = stream.read(&mut request).unwrap();
                stream.write_all(response).unwrap();
                answered += 1;
            }
            answered
        });

        let request = format!("{} http://127.0.0.1:{}/ HTTP/1.1", method, port).into_bytes();
        let size = request.len();
        let context =
            std::sync::Arc::new(ReadOnlyContext::from_boxed(request.into_boxed_slice()).unwrap());
        let result = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(http_request(
                &reqwest::Client::new(),
                Position { offset: 0, size },
                context,
                None,
            ))
            .map(|contexts| {
                let mut body = vec![0u8; contexts[1].size()];
                contexts[1].read(0, &mut body).unwrap();
                body
            });
        (result, server.join().unwrap())
    }

    fn assert_response_error(result: DandelionResult<Vec<u8>>) {
        assert!(matches!(
            result.err().unwrap().error,
            DandelionError::SystemFuncResponseError
        ));
    }

    #[test_log::test]
    fn test_http_get_is_retried_until_the_body_is_complete() {
        let (body, answered) = request(9005, "GET", &[SHORT, SHORT, FULL]);
        assert_eq!(BODY, body.unwrap());
        assert_eq!(3, answered);
    }

    #[test_log::test]
    fn test_http_get_fails_after_the_last_attempt() {
        let (body, answered) = request(9006, "GET", &[SHORT, SHORT, SHORT]);
        assert_response_error(body);
        assert_eq!(3, answered);
    }

    #[test_log::test]
    fn test_http_post_is_not_retried() {
        let (body, answered) = request(9007, "POST", &[SHORT]);
        assert_response_error(body);
        assert_eq!(1, answered);
    }
}
