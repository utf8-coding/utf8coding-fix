// SPDX-License-Identifier: AGPL-3.0-or-later
//! Windows-specific filesystem and editor IPC operations.
#![allow(unsafe_code)]

use std::{io, os::windows::ffi::OsStrExt, path::Path, ptr};
use tokio::net::windows::named_pipe::{NamedPipeServer, ServerOptions};
use windows_sys::Win32::{
    Foundation::LocalFree,
    Security::{
        Authorization::{ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1},
        SECURITY_ATTRIBUTES,
    },
    Storage::FileSystem::{MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW},
};

pub fn pipe_name(id: &str) -> String {
    format!(r"\\.\pipe\teamtype-{id}")
}

pub fn pipe(id: &str, first: bool) -> io::Result<NamedPipeServer> {
    // Only the owner can connect. The Windows default would allow other local users to read.
    let mut descriptor = ptr::null_mut();
    // SAFETY: the SDDL literal is NUL-terminated and the output pointer lives through the call.
    let ok = unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            windows_sys::core::w!("D:P(A;;GA;;;S-1-3-4)"),
            SDDL_REVISION_1,
            &mut descriptor,
            ptr::null_mut(),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    let mut attrs = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor,
        bInheritHandle: 0,
    };
    // SAFETY: both structures are live until CreateNamedPipeW copies the descriptor.
    // The conversion above allocates the descriptor with LocalAlloc.
    unsafe {
        let result = ServerOptions::new()
            .first_pipe_instance(first)
            .reject_remote_clients(true)
            .create_with_security_attributes_raw(pipe_name(id), ptr::from_mut(&mut attrs).cast());
        LocalFree(descriptor);
        result
    }
}

pub fn replace(from: &Path, to: &Path) -> io::Result<()> {
    fn wide(path: &Path) -> io::Result<Vec<u16>> {
        let mut value: Vec<_> = path.as_os_str().encode_wide().collect();
        if value.contains(&0) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        value.push(0);
        Ok(value)
    }
    let (from, to) = (wide(from)?, wide(to)?);
    // SAFETY: both owned UTF-16 buffers include a terminal NUL. No cross-volume copy is allowed.
    let ok = unsafe {
        MoveFileExW(
            from.as_ptr(),
            to.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
