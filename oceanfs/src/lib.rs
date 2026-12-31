//! OceanFS storage primitives. A mounted session resolves its workspace once.
pub mod catalog;
pub mod directory;
#[cfg(target_os = "linux")]
pub mod fuse;
mod import;
pub mod read;
pub mod volume;
mod workspace;

pub use workspace::{Source, create};

#[cfg(target_os = "linux")]
mod session;
#[cfg(target_os = "linux")]
pub use session::VolumeSession;

#[cfg(target_os = "linux")]
pub mod lifecycle;
#[cfg(target_os = "linux")]
pub mod mountinfo;
