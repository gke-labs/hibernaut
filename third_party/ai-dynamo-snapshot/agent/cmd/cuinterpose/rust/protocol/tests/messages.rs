// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

use cuinterpose_protocol::*;
use rustix::net::{SendAncillaryBuffer, SendAncillaryMessage, SendFlags, sendmsg};
use std::fs::File;
use std::io::{IoSlice, Read, Write};
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::os::unix::net::UnixStream;

fn invalid<T>(result: Result<T>) -> &'static str {
    match result {
        Err(Error::Invalid(message)) => message,
        Err(error) => panic!("unexpected error {error:?}"),
        Ok(_) => panic!("accepted"),
    }
}

fn send_with_descriptors(socket: &UnixStream, bytes: &[u8], descriptors: &[BorrowedFd]) {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(8))];
    let mut ancillary = SendAncillaryBuffer::new(&mut space);
    ancillary.push(SendAncillaryMessage::ScmRights(descriptors));
    sendmsg(
        socket,
        &[IoSlice::new(bytes)],
        &mut ancillary,
        SendFlags::NOSIGNAL,
    )
    .unwrap();
}

fn frame(body: &[u8]) -> Vec<u8> {
    [(body.len() as u32).to_le_bytes().as_slice(), body].concat()
}

#[test]
fn decode_rejects_unknown_version_and_trailing_bytes() {
    #[derive(serde::Serialize)]
    struct Message {
        version: u8,
        body: Request,
    }
    let other = rmp_serde::to_vec_named(&Message {
        version: VERSION + 1,
        body: Request::Inspect { namespace_pid: 1 },
    })
    .unwrap();
    assert_eq!(
        invalid(decode::<Request>(&other)),
        "unsupported version or trailing message data"
    );
    let mut bytes = encode(&Request::Inspect { namespace_pid: 1 }).unwrap();
    bytes.push(0);
    assert_eq!(
        invalid(decode::<Request>(&bytes)),
        "unsupported version or trailing message data"
    );
}

#[test]
fn encoding_keeps_the_request_and_state_wire_format() {
    // Field and variant names are encoded, so renaming one makes existing state unreadable.
    let request = Request::Execute {
        namespace_pid: 1,
        operation: Operation::SaveAllocations,
    };
    assert_eq!(
        encode(&request).unwrap(),
        b"\x82\xa7version\x01\xa4body\x83\xa4kind\xa7execute\xadnamespace_pid\x01\
          \xa9operation\xb0save_allocations"
    );
    let state = Manifest::from([(
        1,
        vec![Record::Allocation {
            allocation: AllocationReference {
                id: *b"allocation-id-01",
                creator_pid: 1,
            },
            shared: true,
            peer_access_granted: false,
            size: 4096,
            allocation_type: 1,
            handle_types: 1,
            location: MemoryLocation {
                location_type: 1,
                id: 0,
            },
            virtual_allocation_handle_count: 1,
        }],
    )]);
    assert_eq!(
        encode(&state).unwrap(),
        b"\x82\xa7version\x01\xa4body\x81\x01\x91\x81\xaaallocation\x88\
          \xaaallocation\x82\xa2id\xc4\x10allocation-id-01\xabcreator_pid\x01\
          \xa6shared\xc3\xb3peer_access_granted\xc2\xa4size\xcd\x10\x00\
          \xafallocation_type\x01\xachandle_types\x01\
          \xa8location\x82\xadlocation_type\x01\xa2id\x00\
          \xbfvirtual_allocation_handle_count\x01"
    );
}

#[test]
fn virtual_shareable_handle_has_fixed_layout_and_rejects_bad_version_or_zero_pid() {
    let reference = AllocationReference {
        id: [0x22; 16],
        creator_pid: 0x11223344,
    };
    let encoded = encode_virtual_shareable_handle(reference).unwrap();
    assert_eq!(
        encoded,
        [
            b'C', b'U', b'I', VERSION, 0x44, 0x33, 0x22, 0x11, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22,
            0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22,
        ]
    );
    assert_eq!(
        decode_virtual_shareable_handle(&encoded).unwrap(),
        reference
    );
    let mut unsupported = encoded;
    unsupported[3] = VERSION + 1;
    assert_eq!(
        invalid(decode_virtual_shareable_handle(&unsupported)),
        "invalid virtual shareable handle magic"
    );
    let mut invalid_pid = encoded;
    invalid_pid[4..8].fill(0);
    assert_eq!(
        invalid(decode_virtual_shareable_handle(&invalid_pid)),
        "invalid creator namespace PID"
    );
}

#[test]
fn send_receive_keeps_message_boundaries_and_passes_fd_as_cloexec() {
    let (sender, receiver) = UnixStream::pair().unwrap();
    let fd: OwnedFd = File::open("/dev/zero").unwrap().into();
    let request = Request::Inspect { namespace_pid: 1 };
    send(&sender, &request, Some(&fd)).unwrap();
    send(&sender, &request, None).unwrap();
    let (message, received): (Request, _) = receive(&receiver).unwrap();
    assert!(matches!(message, Request::Inspect { namespace_pid: 1 }));
    let received = received.unwrap();
    assert!(
        rustix::io::fcntl_getfd(&received)
            .unwrap()
            .contains(rustix::io::FdFlags::CLOEXEC)
    );
    let mut bytes = [1; 4];
    File::from(received).read_exact(&mut bytes).unwrap();
    assert_eq!(bytes, [0; 4]);
    assert!(receive::<Request>(&receiver).unwrap().1.is_none());
}

#[test]
fn receive_reassembles_frame_split_at_ancillary_data_boundaries() {
    let (sender, receiver) = UnixStream::pair().unwrap();
    let frame = frame(&encode(&Request::Inspect { namespace_pid: 1 }).unwrap());
    let fd: OwnedFd = File::open("/dev/null").unwrap().into();
    // unix(7): a stream read stops after data that carries ancillary data. The prefix
    // arrives as frame[..1] and frame[1..4], as after a partial sendmsg in send, and the
    // body as frame[4..7] and frame[7..]. read has no control buffer, so the kernel closes
    // the second descriptor.
    send_with_descriptors(&sender, &frame[..1], &[fd.as_fd()]);
    (&sender).write_all(&frame[1..6]).unwrap();
    send_with_descriptors(&sender, &frame[6..7], &[fd.as_fd()]);
    (&sender).write_all(&frame[7..]).unwrap();
    drop(sender);
    let (message, received) = receive::<Request>(&receiver).unwrap();
    assert!(matches!(message, Request::Inspect { namespace_pid: 1 }));
    assert!(received.is_some());
}

#[test]
fn receive_rejects_oversized_length_prefix_before_reading_body() {
    let (mut sender, receiver) = UnixStream::pair().unwrap();
    sender
        .write_all(&((MAX_MESSAGE_BYTES + 1) as u32).to_le_bytes())
        .unwrap();
    // Closing the sender makes a missing limit check fail at EOF instead of blocking.
    drop(sender);
    assert_eq!(
        invalid(receive::<Request>(&receiver)),
        "message exceeds size limit"
    );
}

#[test]
fn receive_closes_passed_fds_on_decode_error_excess_fds_or_truncated_ancillary_data() {
    // The peer reports EOF only after every SCM_RIGHTS duplicate closes, so this
    // detects descriptor leaks on decoding failure, excess descriptors, and a truncated
    // ancillary buffer.
    for count in [1, 2, 8] {
        let (reader, writer) = UnixStream::pair().unwrap();
        reader
            .set_read_timeout(Some(std::time::Duration::from_secs(1)))
            .unwrap();
        let (sender, receiver) = UnixStream::pair().unwrap();
        let body = if count == 1 {
            vec![0xc1]
        } else {
            encode(&Request::Inspect { namespace_pid: 1 }).unwrap()
        };
        send_with_descriptors(&sender, &frame(&body), &[writer.as_fd(); 8][..count]);
        drop(sender);
        drop(writer);
        let result = receive::<Request>(&receiver);
        match count {
            1 => assert!(matches!(result, Err(Error::Decode(_)))),
            2 => assert_eq!(
                invalid(result),
                "control socket received excess descriptors"
            ),
            8 => assert_eq!(invalid(result), "control socket ancillary data truncated"),
            _ => unreachable!(),
        }
        assert_eq!((&reader).read(&mut [0]).unwrap(), 0);
    }
}

#[test]
fn connect_times_out_when_listener_backlog_is_full() {
    use rustix::net::{AddressFamily, SocketAddrUnix, SocketType, bind, listen, socket};
    use std::time::{Duration, Instant};
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("backlog.sock");
    let listener = socket(AddressFamily::UNIX, SocketType::STREAM, None).unwrap();
    bind(&listener, &SocketAddrUnix::new(&path).unwrap()).unwrap();
    listen(&listener, 0).unwrap();
    // Linux permits backlog + 1 pending connections.
    let _pending = cuinterpose_protocol::connect(&path, Duration::from_millis(100)).unwrap();
    let started = Instant::now();
    let error = cuinterpose_protocol::connect(&path, Duration::from_millis(100)).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
    assert!(started.elapsed() >= Duration::from_millis(50));
    // Only a unit error, such as reading 100 ms as 100 s, can reach this bound. A loaded
    // host delays the wakeup by far less.
    assert!(started.elapsed() < Duration::from_secs(60));
}

#[test]
fn send_fds_and_receive_fds_pass_carrier_and_watermark_pair_and_reject_excess() {
    let (sender, receiver) = UnixStream::pair().unwrap();
    let fd_zero: OwnedFd = File::open("/dev/zero").unwrap().into();
    let fd_null: OwnedFd = File::open("/dev/null").unwrap().into();
    let request = Request::SaveSidecarAllocations {
        namespace_pid: 7,
        owners: Vec::new(),
        uploader_reserve_mib: None,
        active_peers: None,
    };
    send_fds(&sender, &request, &[fd_zero.as_fd(), fd_null.as_fd()]).unwrap();
    let (decoded, [first, second]): (Request, _) = receive_fds(&receiver, 2).unwrap();
    assert!(matches!(
        decoded,
        Request::SaveSidecarAllocations {
            namespace_pid: 7,
            ..
        }
    ));
    let mut first_file = File::from(first.expect("carrier fd"));
    let mut second_file = File::from(second.expect("watermark fd"));
    let mut buf = [0xffu8; 4];
    first_file.read_exact(&mut buf).unwrap();
    assert_eq!(buf, [0u8; 4]);
    assert_eq!(second_file.read(&mut buf).unwrap(), 0);

    // Passing 3 descriptors when max_fds is 2 must fail and close all descriptors.
    let (eof_reader, eof_writer) = UnixStream::pair().unwrap();
    eof_reader
        .set_read_timeout(Some(std::time::Duration::from_secs(1)))
        .unwrap();
    let body = encode(&request).unwrap();
    send_with_descriptors(&sender, &frame(&body), &[eof_writer.as_fd(); 3]);
    drop(sender);
    drop(eof_writer);
    assert_eq!(
        invalid(receive_fds::<Request>(&receiver, 2)),
        "control socket received excess descriptors"
    );
    assert_eq!((&eof_reader).read(&mut [0]).unwrap(), 0);
}

#[test]
fn default_carrier_timeout_is_bounded_to_120_seconds() {
    if std::env::var_os("SNAPSHOT_CARRIER_TIMEOUT_SECONDS").is_none() {
        assert_eq!(
            operation_timeout(Operation::SaveAllocations),
            std::time::Duration::from_secs(120)
        );
        assert_eq!(
            operation_timeout(Operation::LoadAllocations),
            std::time::Duration::from_secs(120)
        );
    }
}

#[test]
fn worker_tids_and_expected_bytes_roundtrip_and_default_cleanly() {
    assert_eq!(MAX_CARRIER_BYTES, 2 * 1024 * 1024 * 1024 * 1024);
    let reply = Reply::HookGate {
        paused: true,
        worker_tids: vec![101, 102],
    };
    let encoded = encode(&reply).unwrap();
    let decoded: Reply = decode(&encoded).unwrap();
    match decoded {
        Reply::HookGate {
            paused,
            worker_tids,
        } => {
            assert!(paused);
            assert_eq!(worker_tids, vec![101, 102]);
        }
        other => panic!("unexpected reply {other:?}"),
    }

    let req = Request::LoadSidecarAllocations {
        namespace_pid: 9,
        punch_holes: true,
        expected_bytes: Some(8192),
        active_peers: None,
    };
    let req_bytes = encode(&req).unwrap();
    assert!(
        !req_bytes
            .windows(b"active_peers".len())
            .any(|w| w == b"active_peers"),
        "None active_peers must be omitted on the wire for backward compatibility"
    );
    let decoded_req: Request = decode(&req_bytes).unwrap();
    match decoded_req {
        Request::LoadSidecarAllocations {
            namespace_pid,
            punch_holes,
            expected_bytes,
            active_peers,
        } => {
            assert_eq!(namespace_pid, 9);
            assert!(punch_holes);
            assert_eq!(expected_bytes, Some(8192));
            assert_eq!(active_peers, None);
        }
        other => panic!("unexpected request {other:?}"),
    }

    let load_peers_bytes = encode(&Request::LoadSidecarAllocations {
        namespace_pid: 10,
        punch_holes: false,
        expected_bytes: Some(4096),
        active_peers: Some(8),
    })
    .unwrap();
    match decode::<Request>(&load_peers_bytes).unwrap() {
        Request::LoadSidecarAllocations {
            namespace_pid,
            punch_holes,
            expected_bytes,
            active_peers,
        } => {
            assert_eq!(namespace_pid, 10);
            assert!(!punch_holes);
            assert_eq!(expected_bytes, Some(4096));
            assert_eq!(active_peers, Some(8));
        }
        other => panic!("unexpected request {other:?}"),
    }

    // Dynamic uploader_reserve_mib roundtrips when present and decodes as None for legacy frames.
    let legacy_begin_bytes = encode(&Request::BeginCheckpoint {
        namespace_pid: 11,
        uploader_reserve_mib: None,
    })
    .unwrap();
    assert!(
        !legacy_begin_bytes
            .windows(b"uploader_reserve_mib".len())
            .any(|w| w == b"uploader_reserve_mib"),
        "None uploader_reserve_mib must be omitted on the wire for backward compatibility"
    );
    match decode::<Request>(&legacy_begin_bytes).unwrap() {
        Request::BeginCheckpoint {
            namespace_pid,
            uploader_reserve_mib,
        } => {
            assert_eq!(namespace_pid, 11);
            assert_eq!(uploader_reserve_mib, None);
        }
        other => panic!("unexpected request {other:?}"),
    }

    let dyn_save_bytes = encode(&Request::SaveSidecarAllocations {
        namespace_pid: 12,
        owners: Vec::new(),
        uploader_reserve_mib: Some(3686),
        active_peers: Some(4),
    })
    .unwrap();
    match decode::<Request>(&dyn_save_bytes).unwrap() {
        Request::SaveSidecarAllocations {
            namespace_pid,
            owners,
            uploader_reserve_mib,
            active_peers,
        } => {
            assert_eq!(namespace_pid, 12);
            assert!(owners.is_empty());
            assert_eq!(uploader_reserve_mib, Some(3686));
            assert_eq!(active_peers, Some(4));
        }
        other => panic!("unexpected request {other:?}"),
    }
}
