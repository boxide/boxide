//! Cross-platform host filesystem engine (`HostFs`), root confinement,
//! case-sensitivity probing, and RBEP v1 capability reporting.

pub mod capabilities;
pub mod case_sensitivity;
pub mod confinement;
pub mod host_fs;

pub use capabilities::{FsCapabilities, rbep_cap};
pub use case_sensitivity::probe_case_sensitivity;
pub use confinement::{ConfinementError, RootConfinement};
pub use host_fs::{DEFAULT_MAX_IO_BYTES, HostFs, HostFsError, ROOT_INO};
