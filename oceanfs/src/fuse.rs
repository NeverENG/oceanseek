//! Linux policy used when negotiating a mount. Both directory paths are required.
use fuser::{InitFlags, KernelConfig};

fn directory_flags(offered: InitFlags) -> InitFlags {
    let plus = InitFlags::FUSE_DO_READDIRPLUS;
    if offered.contains(plus) {
        offered & (plus | InitFlags::FUSE_READDIRPLUS_AUTO)
    } else {
        InitFlags::empty()
    }
}

pub fn configure(config: &mut KernelConfig) -> Result<(), InitFlags> {
    config.add_capabilities(directory_flags(config.capabilities()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_requires_plus_and_writeback_is_never_requested() {
        let plus = InitFlags::FUSE_DO_READDIRPLUS;
        let auto = InitFlags::FUSE_READDIRPLUS_AUTO;
        assert!(directory_flags(auto).is_empty());
        assert_eq!(directory_flags(plus), plus);
        assert_eq!(directory_flags(InitFlags::all()), plus | auto);
    }
}
