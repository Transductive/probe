//! Dedicated Tokio runtime and worker-thread CPU accounting for each engine.
//!
//! Thread CPU clocks provide per-engine attribution while backend resource sampling
//! captures shared process and container constraints.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    thread::ThreadId,
    time::{Duration, Instant},
};

use anyhow::Result;
use tokio::runtime::{Builder, Handle, Runtime};

#[cfg(target_os = "linux")]
struct ThreadClock(libc::clockid_t);

#[cfg(target_os = "linux")]
impl ThreadClock {
    fn current() -> Option<Self> {
        let mut id = 0;
        // pthread CPU clocks can be sampled from another thread while the owner is alive.
        (unsafe { libc::pthread_getcpuclockid(libc::pthread_self(), &mut id) } == 0)
            .then_some(Self(id))
    }

    fn nanos(&self) -> Option<u64> {
        let mut time = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        (unsafe { libc::clock_gettime(self.0, &mut time) } == 0)
            .then(|| time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64)
    }
}

#[cfg(windows)]
struct ThreadClock(usize);

#[cfg(windows)]
impl ThreadClock {
    fn current() -> Option<Self> {
        use windows_sys::Win32::System::Threading::{
            GetCurrentThreadId, OpenThread, THREAD_QUERY_LIMITED_INFORMATION,
        };
        let handle =
            unsafe { OpenThread(THREAD_QUERY_LIMITED_INFORMATION, 0, GetCurrentThreadId()) };
        (!handle.is_null()).then_some(Self(handle as usize))
    }

    fn nanos(&self) -> Option<u64> {
        use windows_sys::Win32::{Foundation::FILETIME, System::Threading::GetThreadTimes};
        let (mut creation, mut exit, mut kernel, mut user) = (
            FILETIME::default(),
            FILETIME::default(),
            FILETIME::default(),
            FILETIME::default(),
        );
        let ok = unsafe {
            GetThreadTimes(
                self.0 as _,
                &mut creation,
                &mut exit,
                &mut kernel,
                &mut user,
            )
        };
        let ticks =
            |time: FILETIME| (u64::from(time.dwHighDateTime) << 32) | u64::from(time.dwLowDateTime);
        (ok != 0).then(|| (ticks(kernel) + ticks(user)) * 100)
    }
}

#[cfg(windows)]
impl Drop for ThreadClock {
    fn drop(&mut self) {
        unsafe {
            windows_sys::Win32::Foundation::CloseHandle(self.0 as _);
        }
    }
}

#[cfg(not(any(target_os = "linux", windows)))]
struct ThreadClock;

#[cfg(not(any(target_os = "linux", windows)))]
impl ThreadClock {
    fn current() -> Option<Self> {
        None
    }
    fn nanos(&self) -> Option<u64> {
        None
    }
}

struct ThreadSample {
    clock: ThreadClock,
    initial: u64,
    elapsed: u64,
}

impl ThreadSample {
    fn update(&mut self) {
        if let Some(nanos) = self.clock.nanos() {
            self.elapsed = nanos.saturating_sub(self.initial);
        }
    }
}

struct CpuState {
    threads: HashMap<ThreadId, ThreadSample>,
    completed_nanos: u64,
    last_nanos: u64,
    last_sample: Instant,
    utilization: Option<f64>,
}

pub struct CpuSnapshot {
    pub seconds: f64,
    pub utilization: Option<f64>,
    pub sampled_threads: usize,
    pub sampled_at: Instant,
}

struct CpuTracker {
    state: Mutex<CpuState>,
    cores: usize,
}

impl CpuTracker {
    fn new(cores: usize) -> Self {
        Self {
            cores,
            state: Mutex::new(CpuState {
                threads: HashMap::new(),
                completed_nanos: 0,
                last_nanos: 0,
                last_sample: Instant::now(),
                utilization: None,
            }),
        }
    }

    fn register(&self) {
        if let Some(clock) = ThreadClock::current()
            && let Some(initial) = clock.nanos()
        {
            self.state.lock().unwrap().threads.insert(
                std::thread::current().id(),
                ThreadSample {
                    clock,
                    initial,
                    elapsed: 0,
                },
            );
        }
    }

    fn unregister(&self) {
        let mut state = self.state.lock().unwrap();
        if let Some(mut sample) = state.threads.remove(&std::thread::current().id()) {
            sample.update();
            state.completed_nanos = state.completed_nanos.saturating_add(sample.elapsed);
        }
    }

    fn snapshot(&self) -> CpuSnapshot {
        let mut state = self.state.lock().unwrap();
        let elapsed = state.last_sample.elapsed();
        if elapsed >= Duration::from_millis(250) {
            let mut nanos = state.completed_nanos;
            for sample in state.threads.values_mut() {
                sample.update();
                nanos = nanos.saturating_add(sample.elapsed);
            }
            state.utilization = (!state.threads.is_empty()).then(|| {
                nanos.saturating_sub(state.last_nanos) as f64
                    / 1e9
                    / elapsed.as_secs_f64()
                    / self.cores as f64
            });
            state.last_nanos = nanos;
            state.last_sample = Instant::now();
        }
        CpuSnapshot {
            seconds: state.last_nanos as f64 / 1e9,
            utilization: state.utilization,
            sampled_threads: state.threads.len(),
            sampled_at: state.last_sample,
        }
    }
}

pub struct EngineRuntime {
    runtime: Option<Runtime>,
    cpu: Arc<CpuTracker>,
}

impl EngineRuntime {
    pub fn new(id: usize, cores: usize) -> Result<Self> {
        let cpu = Arc::new(CpuTracker::new(cores));
        let start = cpu.clone();
        let stop = cpu.clone();
        let runtime = Builder::new_multi_thread()
            .worker_threads(cores)
            .thread_name(format!("probe-engine-{id}"))
            .on_thread_start(move || start.register())
            .on_thread_stop(move || stop.unregister())
            .enable_all()
            .build()?;
        Ok(Self {
            runtime: Some(runtime),
            cpu,
        })
    }

    pub fn handle(&self) -> &Handle {
        self.runtime.as_ref().unwrap().handle()
    }
    pub fn cpu(&self) -> CpuSnapshot {
        self.cpu.snapshot()
    }
}

impl Drop for EngineRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}
