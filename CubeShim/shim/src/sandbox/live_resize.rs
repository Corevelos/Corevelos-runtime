// Copyright (c) 2026 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0
//

//! Pure planning for live CPU/memory hotplug scale-up.
//!
//! Kept free of VMM and guest-agent handles so the bounds, alignment and
//! no-op rules can be unit-tested without a running sandbox. `SandBox`
//! applies the plan returned here.

use super::config::VmResource;
use crate::capabilities;
use crate::common::CResult;

/// ACPI memory hotplug DIMM alignment required by Cloud Hypervisor.
pub const MEMORY_HOTPLUG_STEP_MIB: u32 = 128;

/// What `SandBox::resize_vm_live` must ask the VMM and guest to do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveResizePlan {
    /// Effective target vCPU count after the resize.
    pub target_cpu: u32,
    /// Effective target memory in MiB after the resize.
    pub target_memory_mib: u32,
    /// New vCPU count for Cloud Hypervisor, or `None` when CPU is unchanged.
    pub desired_vcpus: Option<u8>,
    /// Desired total guest RAM in bytes, or `None` when memory is unchanged.
    pub desired_ram: Option<u64>,
    /// Number of CPUs added by this resize.
    pub added_cpus: u32,
    /// True when the target raises the vCPU count.
    pub cpu_changed: bool,
    /// True when the target raises the memory size.
    pub memory_changed: bool,
}

fn invalid(message: impl std::fmt::Display) -> String {
    capabilities::coded_resize(capabilities::ERR_RESIZE_INVALID_ARGUMENT, message)
}

/// Validate a live resize request against the current VM resource spec and
/// return the work to perform, or `None` when both targets equal the current
/// values (idempotent no-op).
///
/// `requested_cpu` is a whole vCPU count and `requested_memory_mib` is MiB;
/// either may be 0 to keep the current dimension. Scale-down is rejected.
pub fn plan_live_resize(
    res: &VmResource,
    requested_cpu: u32,
    requested_memory_mib: u32,
    arch: &str,
) -> CResult<Option<LiveResizePlan>> {
    let target_cpu = if requested_cpu == 0 {
        res.cpu
    } else {
        requested_cpu
    };
    let target_memory = if requested_memory_mib == 0 {
        res.memory
    } else {
        requested_memory_mib as u64
    };

    if target_cpu == res.cpu && target_memory == res.memory {
        return Ok(None);
    }
    if arch != "x86_64" {
        return Err(capabilities::coded_resize(
            capabilities::ERR_RESIZE_UNSUPPORTED,
            format!(
                "live CPU/memory resize is only supported on x86_64 hosts (current arch: {arch})"
            ),
        ));
    }
    if target_cpu < res.cpu {
        return Err(invalid(format!(
            "cpu scale-down is not supported (current {}, requested {})",
            res.cpu, target_cpu
        )));
    }
    if target_memory < res.memory {
        return Err(invalid(format!(
            "memory scale-down is not supported (current {} MiB, requested {} MiB)",
            res.memory, target_memory
        )));
    }

    let max_cpu = res.effective_max_cpu();
    if target_cpu > max_cpu {
        return Err(invalid(format!(
            "requested cpu ({}) exceeds max_cpu ({})",
            target_cpu, max_cpu
        )));
    }
    let max_memory = res.effective_max_memory();
    if target_memory > max_memory {
        return Err(invalid(format!(
            "requested memory ({} MiB) exceeds max_memory ({} MiB)",
            target_memory, max_memory
        )));
    }

    let target_memory_mib = u32::try_from(target_memory)
        .map_err(|_| invalid("requested memory exceeds the supported range"))?;
    let target_vcpus = u8::try_from(target_cpu)
        .map_err(|_| invalid(format!("target vcpus {} exceeds u8::MAX", target_cpu)))?;

    let cpu_changed = target_cpu > res.cpu;
    let memory_changed = target_memory > res.memory;
    if memory_changed && (target_memory - res.memory) % MEMORY_HOTPLUG_STEP_MIB as u64 != 0 {
        return Err(invalid(format!(
            "memory growth must be a multiple of {} MiB",
            MEMORY_HOTPLUG_STEP_MIB
        )));
    }

    Ok(Some(LiveResizePlan {
        target_cpu,
        target_memory_mib,
        desired_vcpus: cpu_changed.then_some(target_vcpus),
        desired_ram: memory_changed.then(|| target_memory_mib as u64 * 1024 * 1024),
        added_cpus: target_cpu - res.cpu,
        cpu_changed,
        memory_changed,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base() -> VmResource {
        VmResource {
            cpu: 2,
            memory: 1024,
            max_cpu: 8,
            max_memory: 4096,
            snap_cpu: 2,
            snap_memory: 1024,
            ..Default::default()
        }
    }

    #[test]
    fn noop_returns_none() {
        let res = base();
        assert_eq!(plan_live_resize(&res, 0, 0, "x86_64").unwrap(), None);
        assert_eq!(plan_live_resize(&res, 2, 0, "x86_64").unwrap(), None);
        assert_eq!(plan_live_resize(&res, 0, 1024, "x86_64").unwrap(), None);
    }

    #[test]
    fn scales_cpu_and_memory_together() {
        let plan = plan_live_resize(&base(), 4, 2048, "x86_64")
            .unwrap()
            .expect("plan");
        assert_eq!(plan.target_cpu, 4);
        assert_eq!(plan.target_memory_mib, 2048);
        assert_eq!(plan.desired_vcpus, Some(4));
        assert_eq!(plan.desired_ram, Some(2048 * 1024 * 1024));
        assert_eq!(plan.added_cpus, 2);
        assert!(plan.cpu_changed);
        assert!(plan.memory_changed);
    }

    #[test]
    fn scales_memory_only() {
        let plan = plan_live_resize(&base(), 0, 2048, "x86_64")
            .unwrap()
            .expect("plan");
        assert_eq!(plan.desired_vcpus, None);
        assert_eq!(plan.desired_ram, Some(2048 * 1024 * 1024));
        assert_eq!(plan.added_cpus, 0);
        assert!(!plan.cpu_changed);
        assert!(plan.memory_changed);
    }

    #[test]
    fn scales_cpu_only() {
        let plan = plan_live_resize(&base(), 4, 0, "x86_64")
            .unwrap()
            .expect("plan");
        assert_eq!(plan.desired_vcpus, Some(4));
        assert_eq!(plan.desired_ram, None);
        assert_eq!(plan.added_cpus, 2);
        assert!(plan.cpu_changed);
        assert!(!plan.memory_changed);
    }

    #[test]
    fn rejects_scale_down() {
        let res = base();
        let err = plan_live_resize(&res, 1, 0, "x86_64").unwrap_err();
        assert!(
            err.starts_with(capabilities::ERR_RESIZE_INVALID_ARGUMENT),
            "{err}"
        );
        let err = plan_live_resize(&res, 0, 512, "x86_64").unwrap_err();
        assert!(
            err.starts_with(capabilities::ERR_RESIZE_INVALID_ARGUMENT),
            "{err}"
        );
    }

    #[test]
    fn rejects_targets_above_ceilings() {
        let res = base();
        let err = plan_live_resize(&res, 16, 0, "x86_64").unwrap_err();
        assert!(err.contains("max_cpu"), "{err}");
        let err = plan_live_resize(&res, 0, 8192, "x86_64").unwrap_err();
        assert!(err.contains("max_memory"), "{err}");
    }

    #[test]
    fn rejects_unaligned_memory_growth() {
        let res = base();
        let err = plan_live_resize(&res, 0, 1024 + 127, "x86_64").unwrap_err();
        assert!(
            err.starts_with(capabilities::ERR_RESIZE_INVALID_ARGUMENT),
            "{err}"
        );
        assert!(plan_live_resize(&res, 0, 1024 + 128, "x86_64").is_ok());
    }

    #[test]
    fn rejects_non_x86_64_when_a_change_is_requested() {
        let err = plan_live_resize(&base(), 4, 0, "aarch64").unwrap_err();
        assert!(
            err.starts_with(capabilities::ERR_RESIZE_UNSUPPORTED),
            "{err}"
        );
        // No-op remains a no-op on unsupported hosts.
        assert_eq!(plan_live_resize(&base(), 0, 0, "aarch64").unwrap(), None);
    }

    #[test]
    fn rejects_vcpu_overflow() {
        let res = VmResource {
            cpu: 2,
            memory: 1024,
            max_cpu: 1000,
            max_memory: 1024,
            snap_cpu: 2,
            snap_memory: 1024,
            ..Default::default()
        };
        let err = plan_live_resize(&res, 300, 0, "x86_64").unwrap_err();
        assert!(err.contains("u8::MAX"), "{err}");
    }

    #[test]
    fn ceiling_defaults_to_current_when_not_declared() {
        let res = VmResource {
            cpu: 2,
            memory: 1024,
            snap_cpu: 2,
            snap_memory: 1024,
            ..Default::default()
        };
        let err = plan_live_resize(&res, 4, 0, "x86_64").unwrap_err();
        assert!(err.contains("max_cpu"), "{err}");
        assert_eq!(plan_live_resize(&res, 2, 1024, "x86_64").unwrap(), None);
    }
}
