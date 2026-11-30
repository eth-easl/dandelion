use std::{
    sync::{
        atomic::{AtomicUsize, Ordering::SeqCst},
        Arc, RwLock,
    },
    task::Poll,
    time::Instant,
};

use crate::{
    client::{remote_queue_client_logic, remote_queue_server_logic, QueueOption},
    data::ExportRegistry,
    proto::{
        queue_message, remote_message, response, Engine, Invocation, RepeatedEngines,
        RepeatedInvocations, Response,
    },
};
use dandelion_commons::{records::Recorder, DandelionError, RunId};
use dispatcher::queue::WorkQueue;
use futures::{
    task::{Context, Waker},
    FutureExt,
};
use machine_interface::{
    function_driver::{functions::FunctionAlternative, Metadata},
    machine_config::{self, IntoEnumIterator},
    memory_domain::malloc::MallocMemoryDomain,
};
use tokio::sync::mpsc;

const EXPECTED_ERROR: DandelionError = DandelionError::NotImplemented;
fn compute_invocation(
    invocation_id: u32,
    function_id: String,
    caching: bool,
    run_id: RunId,
) -> Invocation {
    Invocation {
        invocation_id,
        function_id,
        metadata_sets: vec![],
        caching,
        run_id: run_id.to_string(),
    }
}

fn dummy_work(
    engine_type: machine_config::EngineType,
) -> machine_interface::function_driver::WorkToDo {
    let function_id = Arc::new("dummy_function".to_string());
    machine_interface::function_driver::WorkToDo::FunctionArguments {
        function_id: function_id.clone(),
        function_alternatives: vec![Arc::new(FunctionAlternative {
            engine: engine_type,
            context_size: 0,
            path: "".to_string(),
            domain: Arc::new(Box::new(MallocMemoryDomain {})),
            function: RwLock::new(None),
        })],
        input_sets: vec![],
        metadata: Arc::new(Metadata {
            input_sets: vec![],
            output_sets: vec![],
            min_set_bytes: vec![],
        }),
        caching: false,
        recorder: Recorder::new(RunId::from_u128(17), function_id, Instant::now()),
    }
}

async fn mock_dispatcher(work_queue: WorkQueue, engine_type: machine_config::EngineType) {
    let result = work_queue.do_work(dummy_work(engine_type), 0).await;
    let error = if let Err(error) = result {
        error.error
    } else {
        panic!("Received work response instead of expected err")
    };
    assert_eq!(
        DandelionError::Multinode(dandelion_commons::MultinodeError::RequestFailed(
            EXPECTED_ERROR.to_string()
        ),),
        error
    );
}

#[cfg(feature = "exactly-once")]
#[tokio::test]
async fn result_journaled_during_replay_is_sent_before_the_marker() {
    use super::{io_completion_delivery_loop, parse_io_completion_line};
    use machine_interface::{
        composition::IoRequestId,
        function_driver::{
            functions::SystemFunction,
            system_driver::recovery_log::{
                IoCompletionData, IoCompletionItem, IoCompletionOutputSet, IoCompletionRecord,
            },
        },
    };

    let record = |index: usize| IoCompletionRecord {
        id: IoRequestId {
            run_id: RunId::now_v7(),
            io_path: vec![1].into(),
            request_item_index: index,
        },
        function: SystemFunction::HTTP,
        claim_id: None,
        outputs: vec![IoCompletionOutputSet {
            set_index: 0,
            set_name: "headers".to_string(),
            items: vec![IoCompletionItem {
                identifier: "item".to_string(),
                key: 0,
                location: IoCompletionData::Remote {
                    node_id: 2,
                    data_id: index as u64,
                    size: 1,
                },
            }],
        }],
    };
    let root = std::env::temp_dir().join(format!("dandelion-replay-cutoff-{}", RunId::now_v7()));
    let registry = ExportRegistry::with_durable_storage(2, &root).await.unwrap();
    assert!(registry
        .append_io_completion_record(&record(0), None)
        .await
        .unwrap());

    let (sender, mut receiver) = mpsc::channel(1);
    sender
        .send(remote_message::RemoteMessage::IoReplayComplete(false))
        .await
        .unwrap();
    let replay = tokio::spawn(io_completion_delivery_loop(registry.clone(), sender));
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    assert!(registry
        .append_io_completion_record(&record(1), None)
        .await
        .unwrap());

    let mut delivered = Vec::new();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        receiver.recv().await.unwrap();
        loop {
            match receiver.recv().await.unwrap() {
                remote_message::RemoteMessage::IoCompletion(delivery) => delivered.push(
                    parse_io_completion_line(&delivery.journal_line)
                        .unwrap()
                        .unwrap()
                        .id
                        .request_item_index,
                ),
                remote_message::RemoteMessage::IoReplayComplete(true) => break,
                _ => panic!("unexpected message during replay"),
            }
        }
    })
    .await
    .expect("the marker should follow the journaled results");
    assert_eq!(delivered, vec![0, 1]);
    replay.abort();
    tokio::fs::remove_dir_all(root).await.unwrap();
}

#[cfg(feature = "exactly-once")]
#[tokio::test]
async fn owner_skips_malformed_completion_and_keeps_the_connection() {
    let registry = ExportRegistry::new(1);
    let (session, _) = registry.io_node_connected(2, 1);
    let (to_owner, messages) = mpsc::channel(4);
    let (to_worker, mut replies) = mpsc::channel(4);
    let (deletions, _) = mpsc::unbounded_channel();
    let owner = tokio::spawn(remote_queue_server_logic(
        messages, to_owner.clone(), to_worker, WorkQueue::init(), registry, deletions, 2, 0, session,
    ));
    let run_id = RunId::now_v7();
    let line = format!(
        "event=io_function_completed run_id={run_id} io_path=/3 request_item_index=1 function=HTTP claim_id=1 owner_incarnation=7 payload_b64=!"
    );
    to_owner
        .send(QueueOption::Message(
            remote_message::RemoteMessage::IoCompletion(crate::proto::IoCompletionDelivery {
                journal_line: line,
            }),
            None,
        ))
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(200), replies.recv())
            .await
            .is_err()
    );
    assert!(!owner.is_finished());
    owner.abort();
}

#[test_log::test]
fn test_remote_queue_server() {
    let work_queue = WorkQueue::init();
    // add an initial amount of remote cores, since that message is processed before the main state machine starts
    work_queue.add_remote_cores(2);
    let engine_type = machine_config::EngineType::iter().next().unwrap();
    let (remote_data_deletion_sender, _remote_data_deletion_receiver) = mpsc::unbounded_channel();

    let (queue_option_sender, queue_option_receiver) = mpsc::channel(64);
    let (queue_message_sender, mut queue_message_receiver) = mpsc::channel(64);

    let mut context = Context::from_waker(Waker::noop());
    let mut server_future = Box::pin(remote_queue_server_logic(
        queue_option_receiver,
        queue_option_sender.clone(),
        queue_message_sender,
        work_queue.clone(),
        ExportRegistry::new(1),
        remote_data_deletion_sender,
        0,
        2,
        #[cfg(feature = "exactly-once")]
        0,
    ));

    // add functions to the work queue and wait for their resolution
    let mut test_composition_1 = Box::pin(mock_dispatcher(work_queue.clone(), engine_type));
    let mut test_composition_2 = Box::pin(mock_dispatcher(work_queue.clone(), engine_type));
    let mut test_composition_3 = Box::pin(mock_dispatcher(work_queue.clone(), engine_type));
    let mut test_composition_4 = Box::pin(mock_dispatcher(work_queue.clone(), engine_type));

    // enqueue two functions
    assert_eq!(Poll::Pending, test_composition_1.poll_unpin(&mut context));
    assert_eq!(Poll::Pending, test_composition_2.poll_unpin(&mut context));
    assert_eq!(Poll::Pending, test_composition_3.poll_unpin(&mut context));

    // send first request for work
    queue_option_sender
        .try_send(QueueOption::Message(
            remote_message::RemoteMessage::WorkRequest(RepeatedEngines {
                engines: vec![Engine {
                    engine_type: engine_type as i32,
                    engine_capacity: 2,
                }],
            }),
            None,
        ))
        .unwrap();

    // poll server so the work reqwuest can be handled, then
    // check that there should now be a response from the server with two invocations
    assert_eq!(Poll::Pending, server_future.poll_unpin(&mut context));
    let (first_invocation_id, _second_invocation_id) =
        match queue_message_receiver.try_recv().unwrap() {
            queue_message::QueueMessage::Invocations(RepeatedInvocations { mut invocations }) => {
                assert_eq!(2, invocations.len());
                let Invocation {
                    invocation_id: second_id,
                    function_id,
                    metadata_sets: _,
                    caching: _,
                    ..
                } = invocations.pop().unwrap();
                assert_eq!("dummy_function", function_id);
                let Invocation {
                    invocation_id: first_id,
                    function_id,
                    metadata_sets: _,
                    caching: _,
                    ..
                } = invocations.pop().unwrap();
                assert_eq!("dummy_function", function_id);
                (first_id, second_id)
            }
            other => panic!("Should not receive other message: {:?}", other),
        };

    // ask for more work before sending a response for the first one
    queue_option_sender
        .try_send(QueueOption::Message(
            remote_message::RemoteMessage::WorkRequest(RepeatedEngines {
                engines: vec![Engine {
                    engine_type: engine_type as i32,
                    engine_capacity: 2,
                }],
            }),
            None,
        ))
        .unwrap();

    // check that we get work again
    assert_eq!(Poll::Pending, server_future.poll_unpin(&mut context));
    let third_invocation_id = match queue_message_receiver.try_recv().unwrap() {
        queue_message::QueueMessage::Invocations(RepeatedInvocations { mut invocations }) => {
            assert_eq!(1, invocations.len());
            let Invocation {
                invocation_id,
                function_id,
                metadata_sets: _,
                caching: _,
                ..
            } = invocations.pop().unwrap();
            assert_eq!("dummy_function", function_id);
            invocation_id
        }
        other => panic!("Should not receive other message: {:?}", other),
    };

    // ask for more work again, queue should now be empty
    queue_option_sender
        .try_send(QueueOption::Message(
            remote_message::RemoteMessage::WorkRequest(RepeatedEngines {
                engines: vec![Engine {
                    engine_type: engine_type as i32,
                    engine_capacity: 2,
                }],
            }),
            None,
        ))
        .unwrap();

    // expect message that there was no work
    assert_eq!(Poll::Pending, server_future.poll_unpin(&mut context));
    match queue_message_receiver.try_recv().unwrap() {
        queue_message::QueueMessage::NoWork(no_work) => assert!(no_work),
        other => panic!("Should not receive other message: {:?}", other),
    }

    // send back results out of order, start with second
    queue_option_sender
        .try_send(QueueOption::Message(
            remote_message::RemoteMessage::Response(Response {
                invocation_id: third_invocation_id,
                response: Some(response::Response::ErrorMsg(EXPECTED_ERROR.to_string())),
            }),
            None,
        ))
        .unwrap();

    // let the server process the response
    assert_eq!(Poll::Pending, server_future.poll_unpin(&mut context));
    // expect the result to be passed through the future
    assert_eq!(Poll::Ready(()), test_composition_3.poll_unpin(&mut context));

    // add another function to the queue
    assert_eq!(Poll::Pending, test_composition_4.poll_unpin(&mut context));
    // send the queuing notification
    queue_option_sender
        .try_send(QueueOption::WorkAvailable)
        .unwrap();

    // check that the server sends out another work available message
    assert_eq!(Poll::Pending, server_future.poll_unpin(&mut context));
    match queue_message_receiver.try_recv().unwrap() {
        queue_message::QueueMessage::NoWork(no_work) => assert!(!no_work),
        other => panic!("Should not receive other message: {:?}", other),
    }

    // ask for that work
    queue_option_sender
        .try_send(QueueOption::Message(
            remote_message::RemoteMessage::WorkRequest(RepeatedEngines {
                engines: vec![Engine {
                    engine_type: engine_type as i32,
                    engine_capacity: 2,
                }],
            }),
            None,
        ))
        .unwrap();

    // check the third function is also sent out
    assert_eq!(Poll::Pending, server_future.poll_unpin(&mut context));
    let fourth_invocation_id = match queue_message_receiver.try_recv().unwrap() {
        queue_message::QueueMessage::Invocations(RepeatedInvocations { mut invocations }) => {
            assert_eq!(1, invocations.len());
            let Invocation {
                invocation_id,
                function_id,
                metadata_sets: _,
                caching: _,
                ..
            } = invocations.pop().unwrap();
            assert_eq!("dummy_function", function_id);
            invocation_id
        }
        other => panic!("should not receive other message: {:?}", other),
    };

    // send back the remaining results
    queue_option_sender
        .try_send(QueueOption::Message(
            remote_message::RemoteMessage::Response(Response {
                invocation_id: fourth_invocation_id,
                response: Some(response::Response::ErrorMsg(EXPECTED_ERROR.to_string())),
            }),
            None,
        ))
        .unwrap();
    queue_option_sender
        .try_send(QueueOption::Message(
            remote_message::RemoteMessage::Response(Response {
                invocation_id: first_invocation_id,
                response: Some(response::Response::ErrorMsg(EXPECTED_ERROR.to_string())),
            }),
            None,
        ))
        .unwrap();

    // poll server to process
    assert_eq!(Poll::Pending, server_future.poll_unpin(&mut context));
    assert_eq!(Poll::Ready(()), test_composition_1.poll_unpin(&mut context));
    assert_eq!(Poll::Ready(()), test_composition_4.poll_unpin(&mut context))
}
#[test_log::test]
fn test_remote_queue_client() {
    // constants used in the test
    let expected_function_id = "dummy function".to_string();
    const INVOCATION_ID: u32 = 7;

    let (dispatcher_sender, mut dispatcher_receiver) = mpsc::channel(64);
    let (poll_option_sender, poll_option_receiver) = mpsc::channel(64);
    let (remote_message_sender, mut remote_message_receiver) = mpsc::channel(64);

    let dispatcher_send =
        |registry, duration, invocation_id, function_id, caching, inputs, recorder| {
            dispatcher_sender
                .blocking_send((
                    registry,
                    duration,
                    invocation_id,
                    function_id,
                    caching,
                    inputs,
                    recorder,
                ))
                .unwrap();
        };

    let mut context = Context::from_waker(Waker::noop());
    let mut client_future = Box::pin(remote_queue_client_logic(
        poll_option_receiver,
        remote_message_sender,
        dispatcher_send,
        || 0,
        0,
        ExportRegistry::new(1),
        0,
    ));

    // send message with the number of local cores and that the local queue state has changed
    poll_option_sender
        .try_send(crate::client::PollingOption::LocalCoreCountChanged(3))
        .unwrap();

    // receive the message about the updated core count
    assert_eq!(Poll::Pending, client_future.poll_unpin(&mut context));
    match remote_message_receiver.try_recv().unwrap() {
        remote_message::RemoteMessage::NodeUpdate(update) => assert_eq!(3, update.num_local_cores),
        remote_message => panic!("Expected work request not {:?}", remote_message),
    }

    // update local queue state
    poll_option_sender
        .try_send(crate::client::PollingOption::IdleChanged)
        .unwrap();
    assert_eq!(Poll::Pending, client_future.poll_unpin(&mut context));
    match remote_message_receiver.try_recv().unwrap() {
        remote_message::RemoteMessage::WorkRequest(engines) => {
            assert!(!engines.engines.is_empty());
            assert_eq!(3, engines.engines[0].engine_capacity);
        }
        remote_message => panic!("Expected work request not {:?}", remote_message),
    }

    // send work
    poll_option_sender
        .try_send(crate::client::PollingOption::Message(
            Ok(queue_message::QueueMessage::Invocations(
                RepeatedInvocations {
                    invocations: vec![
                        compute_invocation(
                            INVOCATION_ID,
                            expected_function_id.clone(),
                            true,
                            RunId::from_u128(31),
                        ),
                        compute_invocation(
                            INVOCATION_ID + 1,
                            expected_function_id.clone(),
                            true,
                            RunId::from_u128(32),
                        ),
                    ],
                },
            )),
            None,
        ))
        .unwrap();

    // poll client and check dispatcher queue for the work that was received
    assert_eq!(Poll::Pending, client_future.poll_unpin(&mut context));
    let _invocation_id_1 = match dispatcher_receiver.poll_recv(&mut context) {
        Poll::Ready(Some((
            _registry,
            _duration,
            invocation_id,
            function_id,
            caching,
            _inputs,
            _recorder,
        ))) => {
            assert!(caching);
            assert_eq!(expected_function_id, function_id.as_str());
            invocation_id
        }
        Poll::Pending | Poll::Ready(None) => panic!("Should receive work now"),
    };
    // there should be another function in the queue
    let _invocation_id_2 = match dispatcher_receiver.poll_recv(&mut context) {
        Poll::Ready(Some((
            _registry,
            _duration,
            invocation_id,
            function_id,
            caching,
            _inputs,
            _recorder,
        ))) => {
            assert!(caching);
            assert_eq!(expected_function_id, function_id.as_str());
            invocation_id
        }
        Poll::Pending | Poll::Ready(None) => panic!("Should receive work now"),
    };

    // notify that queue state has changed
    poll_option_sender
        .try_send(crate::client::PollingOption::IdleChanged)
        .unwrap();

    // should now send request for more work
    assert_eq!(Poll::Pending, client_future.poll_unpin(&mut context));
    match remote_message_receiver.try_recv().unwrap() {
        remote_message::RemoteMessage::WorkRequest(engines) => {
            assert!(!engines.engines.is_empty());
            assert_eq!(1, engines.engines[0].engine_capacity);
        }
        remote_message => panic!("Expected work request not {:?}", remote_message),
    }

    // send work
    poll_option_sender
        .try_send(crate::client::PollingOption::Message(
            Ok(queue_message::QueueMessage::Invocations(
                RepeatedInvocations {
                    invocations: vec![compute_invocation(
                        INVOCATION_ID,
                        expected_function_id.clone(),
                        true,
                        RunId::from_u128(33),
                    )],
                },
            )),
            None,
        ))
        .unwrap();

    // check that we have more work on the reciever
    assert_eq!(Poll::Pending, client_future.poll_unpin(&mut context));
    let invocation_id_3 = match dispatcher_receiver.poll_recv(&mut context) {
        Poll::Ready(Some((
            _registry,
            _duration,
            invocation_id,
            function_id,
            caching,
            _inputs,
            _recorder,
        ))) => {
            assert!(caching);
            assert_eq!(expected_function_id, function_id.as_str());
            invocation_id
        }
        Poll::Pending | Poll::Ready(None) => panic!("Should receive work now"),
    };
    // notify that queue state has changed, should not trigger asking for more work
    poll_option_sender
        .try_send(crate::client::PollingOption::IdleChanged)
        .unwrap();

    // should not lead to asking for more work
    assert_eq!(Poll::Pending, client_future.poll_unpin(&mut context));
    assert!(dispatcher_receiver.is_empty());

    // send back a result, mark the queue as changed and poll to get it processed
    poll_option_sender
        .try_send(crate::client::PollingOption::Results {
            invocation_id: invocation_id_3,
            message: remote_message::RemoteMessage::Response(Response {
                invocation_id: invocation_id_3,
                response: Some(response::Response::ErrorMsg(
                    DandelionError::NotImplemented.to_string(),
                )),
            }),
            exported_data_ids: Vec::new(),
        })
        .unwrap();

    poll_option_sender
        .try_send(crate::client::PollingOption::IdleChanged)
        .unwrap();

    assert_eq!(Poll::Pending, client_future.poll_unpin(&mut context));

    // check the results has been sent out
    match remote_message_receiver.try_recv().unwrap() {
        remote_message::RemoteMessage::Response(Response {
            invocation_id,
            response,
        }) => {
            assert_eq!(INVOCATION_ID, invocation_id);
            match response.unwrap() {
                response::Response::ErrorMsg(error_message) => {
                    assert_eq!(DandelionError::NotImplemented.to_string(), error_message)
                }
                _ => panic!("expected error message"),
            }
        }
        remote_message => panic!("Expected reponse not {:?}", remote_message),
    }

    // check that client send out a request for more.
    // (since it got the result and the queue change, should be able to process both)
    match remote_message_receiver.try_recv().unwrap() {
        remote_message::RemoteMessage::WorkRequest(_) => (),
        remote_message => panic!("Expected work request not {:?}", remote_message),
    }

    // send back that there is none
    poll_option_sender
        .try_send(crate::client::PollingOption::Message(
            Ok(queue_message::QueueMessage::NoWork(true)),
            None,
        ))
        .unwrap();

    // give poller option to receive the message an react
    assert_eq!(Poll::Pending, client_future.poll_unpin(&mut context));
    // check there was no spurious message
    assert!(remote_message_receiver.is_empty());
    assert!(dispatcher_receiver.is_empty());

    // send that more work is now available
    poll_option_sender
        .try_send(crate::client::PollingOption::Message(
            Ok(queue_message::QueueMessage::NoWork(false)),
            None,
        ))
        .unwrap();

    // receive the message asking for more work
    assert_eq!(Poll::Pending, client_future.poll_unpin(&mut context));
    match remote_message_receiver.try_recv().unwrap() {
        remote_message::RemoteMessage::WorkRequest(_) => (),
        remote_message => panic!("Expected work request not {:?}", remote_message),
    }
}

#[test_log::test]
fn test_remote_queue_client_prefetch() {
    // constants used in the test
    let expected_function_id = "dummy function".to_string();
    const INVOCATION_ID: u32 = 7;

    let (dispatcher_sender, mut dispatcher_receiver) = mpsc::channel(64);
    let (poll_option_sender, poll_option_receiver) = mpsc::channel(64);
    let (remote_message_sender, mut remote_message_receiver) = mpsc::channel(64);

    let idle_cores = Arc::new(AtomicUsize::new(0));
    let idle_clone = idle_cores.clone();

    let dispatcher_send =
        |registry, duration, invocation_id, function_id, caching, inputs, recorder| {
            dispatcher_sender
                .blocking_send((
                    registry,
                    duration,
                    invocation_id,
                    function_id,
                    caching,
                    inputs,
                    recorder,
                ))
                .unwrap();
        };

    let mut context = Context::from_waker(Waker::noop());
    let mut client_future = Box::pin(remote_queue_client_logic(
        poll_option_receiver,
        remote_message_sender,
        dispatcher_send,
        || idle_clone.load(SeqCst),
        1,
        ExportRegistry::new(1),
        0,
    ));

    // send message with the number of local cores and that the local queue state has changed
    poll_option_sender
        .try_send(crate::client::PollingOption::LocalCoreCountChanged(1))
        .unwrap();
    idle_cores.store(1, SeqCst);

    assert_eq!(Poll::Pending, client_future.poll_unpin(&mut context));
    match remote_message_receiver.try_recv().unwrap() {
        remote_message::RemoteMessage::NodeUpdate(update) => assert_eq!(1, update.num_local_cores),
        remote_message => panic!("Expected node update, not {:?}", remote_message),
    }

    // expect to ask for work for 1 core
    poll_option_sender
        .try_send(crate::client::PollingOption::IdleChanged)
        .unwrap();
    assert_eq!(Poll::Pending, client_future.poll_unpin(&mut context));
    match remote_message_receiver.try_recv().unwrap() {
        remote_message::RemoteMessage::WorkRequest(engines) => {
            assert!(!engines.engines.is_empty());
            assert_eq!(1, engines.engines[0].engine_capacity);
        }
        remote_message => panic!("Expected work request, not {:?}", remote_message),
    }

    // send back work for 1 core
    poll_option_sender
        .try_send(crate::client::PollingOption::Message(
            Ok(queue_message::QueueMessage::Invocations(
                RepeatedInvocations {
                    invocations: vec![compute_invocation(
                        INVOCATION_ID,
                        expected_function_id.clone(),
                        true,
                        RunId::from_u128(42),
                    )],
                },
            )),
            None,
        ))
        .unwrap();

    // poll client and check dispatcher queue for the work that was received
    assert_eq!(Poll::Pending, client_future.poll_unpin(&mut context));
    let (_, _, invocation_id, function_id, caching, _, _) = dispatcher_receiver.try_recv().unwrap();
    assert_eq!(INVOCATION_ID, invocation_id);
    assert_eq!(expected_function_id, function_id.as_str());
    assert!(caching);

    // notify the client that the number of idle cores went to 0, so should now prefetch one more
    idle_cores.store(0, SeqCst);
    poll_option_sender
        .try_send(crate::client::PollingOption::IdleChanged)
        .unwrap();
    assert_eq!(Poll::Pending, client_future.poll_unpin(&mut context));

    // expect it to ask for 1 more work given the prefetch capacity
    match remote_message_receiver.try_recv().unwrap() {
        remote_message::RemoteMessage::WorkRequest(engines) => {
            assert!(!engines.engines.is_empty());
            assert_eq!(1, engines.engines[0].engine_capacity);
        }
        remote_message => panic!("Expected prefetch work request, not {:?}", remote_message),
    }
}

#[test]
fn worker_data_loss_and_connection_failure_survive_error_message() {
    let lost = DandelionError::Multinode(dandelion_commons::MultinodeError::DataLost(
        "connection refused".to_string(),
    ));
    assert!(matches!(
        crate::client::remote_worker_error(lost.to_string()),
        dandelion_commons::MultinodeError::DataLost(_)
    ));
    assert!(matches!(
        crate::client::remote_worker_error(
            DandelionError::Multinode(dandelion_commons::MultinodeError::ConnectionFailed(
                "connection refused".to_string(),
            ))
            .to_string()
        ),
        dandelion_commons::MultinodeError::ConnectionFailed(_)
    ));
    assert!(matches!(
        crate::client::remote_worker_error(DandelionError::SegmentationFault.to_string()),
        dandelion_commons::MultinodeError::RequestFailed(_)
    ));
}
