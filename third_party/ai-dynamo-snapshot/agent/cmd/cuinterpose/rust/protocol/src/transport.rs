// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

use crate::{Error, MAX_MESSAGE_BYTES, Result, decode, encode};
use rustix::net::{
    RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SendFlags, recvmsg, sendmsg,
};
use serde::{Serialize, de::DeserializeOwned};
use std::io::{self, IoSlice, IoSliceMut, Read, Write};
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

/// Maximum number of file descriptors transferable in a single control frame.
pub const MAX_PASSED_FDS: usize = 2;

/// Connect to a local peer with a bounded wait for space in its listen queue.
///
/// # Errors
/// Returns socket creation, timeout configuration, or connection errors, including
/// rustix rejecting a zero timeout before connecting.
pub fn connect(path: &Path, timeout: Duration) -> io::Result<UnixStream> {
    use rustix::net::sockopt::{Timeout, set_socket_timeout};
    use rustix::net::{AddressFamily, SocketAddrUnix, SocketFlags, SocketType, socket_with};

    let address = SocketAddrUnix::new(path)?;
    let socket = socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::CLOEXEC,
        None,
    )?;
    // On Linux, SO_SNDTIMEO limits blocking AF_UNIX connect calls as well as writes, so
    // it must be set before connecting rather than with the later read and write
    // timeouts.
    set_socket_timeout(&socket, Timeout::Send, Some(timeout))?;
    rustix::net::connect(&socket, &address)?;
    Ok(UnixStream::from(socket))
}

/// Send one message within the size limit, optionally transferring a borrowed
/// descriptor.
///
/// # Errors
/// Returns serialization or socket errors. The caller must close the stream instead of
/// retrying because part of the message or its descriptor may already have been sent.
pub fn send<T: Serialize>(
    socket: &UnixStream,
    message: &T,
    descriptor: Option<&OwnedFd>,
) -> Result<()> {
    match descriptor {
        Some(fd) => send_fds(socket, message, &[fd.as_fd()]),
        None => send_fds(socket, message, &[]),
    }
}

/// Send one message within the size limit, transferring up to [`MAX_PASSED_FDS`]
/// borrowed descriptors via `SCM_RIGHTS`.
///
/// # Errors
/// Rejects descriptor slices longer than [`MAX_PASSED_FDS`] and returns serialization
/// or socket errors.
pub fn send_fds<T: Serialize>(
    socket: &UnixStream,
    message: &T,
    descriptors: &[BorrowedFd<'_>],
) -> Result<()> {
    if descriptors.len() > MAX_PASSED_FDS {
        return Err(Error::Invalid("control socket sent excess descriptors"));
    }
    let body = encode(message)?;
    let mut bytes = Vec::with_capacity(4 + body.len());
    bytes.extend_from_slice(&(body.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&body);
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(MAX_PASSED_FDS))];
    let mut ancillary = SendAncillaryBuffer::new(&mut space);
    if !descriptors.is_empty() {
        ancillary.push(SendAncillaryMessage::ScmRights(descriptors));
    }
    let count = loop {
        match sendmsg(
            socket,
            &[IoSlice::new(&bytes)],
            &mut ancillary,
            SendFlags::NOSIGNAL,
        ) {
            Err(rustix::io::Errno::INTR) => continue,
            result => break result.map_err(io::Error::from)?,
        }
    };
    if count == 0 {
        return Err(Error::Invalid("control socket closed"));
    }
    // Never resend the ancillary FD after a partial sendmsg.
    (&*socket).write_all(&bytes[count..])?;
    Ok(())
}

/// Receive one message within the size limit and take ownership of any transferred
/// descriptor.
///
/// # Errors
/// Rejects truncated or oversized frames, invalid encoding, and excess descriptors.
/// Received descriptors are closed on error, and the caller should close the stream.
pub fn receive<T: DeserializeOwned>(socket: &UnixStream) -> Result<(T, Option<OwnedFd>)> {
    let (message, [first, _]) = receive_fds(socket, 1)?;
    Ok((message, first))
}

/// Receive one message within the size limit and take ownership of up to `max_fds`
/// transferred descriptors (`max_fds <= MAX_PASSED_FDS`).
///
/// # Errors
/// Rejects truncated or oversized frames, invalid encoding, and descriptor counts
/// exceeding `max_fds`. All received descriptors are closed on error.
pub fn receive_fds<T: DeserializeOwned>(
    socket: &UnixStream,
    max_fds: usize,
) -> Result<(T, [Option<OwnedFd>; MAX_PASSED_FDS])> {
    if max_fds > MAX_PASSED_FDS {
        return Err(Error::Invalid("invalid descriptor limit"));
    }
    let mut prefix = [0; 4];
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(MAX_PASSED_FDS + 1))];
    let mut ancillary = RecvAncillaryBuffer::new(&mut space);
    let received = loop {
        match recvmsg(
            socket,
            &mut [IoSliceMut::new(&mut prefix)],
            &mut ancillary,
            RecvFlags::CMSG_CLOEXEC,
        ) {
            Err(rustix::io::Errno::INTR) => continue,
            result => break result.map_err(io::Error::from)?,
        }
    };
    let mut owned: [Option<OwnedFd>; MAX_PASSED_FDS] = [None, None];
    let mut total_fds = 0usize;
    for fd in ancillary
        .drain()
        .filter_map(|message| match message {
            RecvAncillaryMessage::ScmRights(fds) => Some(fds),
            _ => None,
        })
        .flatten()
    {
        if total_fds < MAX_PASSED_FDS {
            owned[total_fds] = Some(fd);
        }
        // Any excess OwnedFd beyond MAX_PASSED_FDS drops right here, closing its FD.
        total_fds += 1;
    }
    if received.bytes == 0 {
        return Err(Error::Invalid("control socket closed"));
    }
    if received.flags.contains(ReturnFlags::CTRUNC) {
        return Err(Error::Invalid("control socket ancillary data truncated"));
    }
    if received.flags.contains(ReturnFlags::TRUNC) {
        return Err(Error::Invalid("control socket message truncated"));
    }
    if total_fds > max_fds {
        return Err(Error::Invalid("control socket received excess descriptors"));
    }
    (&*socket).read_exact(&mut prefix[received.bytes..])?;
    let size = u32::from_le_bytes(prefix) as usize;
    if size > MAX_MESSAGE_BYTES {
        return Err(Error::Invalid("message exceeds size limit"));
    }
    let mut bytes = vec![0; size];
    (&*socket).read_exact(&mut bytes)?;
    // Taking ownership of every received FD before checking or decoding the frame
    // ensures that later errors close all received descriptors.
    Ok((decode(&bytes)?, owned))
}
