// //! Helpers that pin gRPC servers (and the raft loop) onto dedicated OS
// //! threads with private `current_thread` tokio runtimes.
// //!
// //! Two flavours:
// //!
// //! - [`spawn_tokio_thread`] — a plain `current_thread` runtime. Used for
// //!   the client-facing Ledger gRPC server, which is fully `Send` and
// //!   has no `!Send` co-tenants.
// //! - [`spawn_local_thread`] — adds a `tokio::task::LocalSet` on top of
// //!   the runtime, so the future may `spawn_local` further `!Send`
// //!   tasks. Used for the peer-facing Node gRPC thread, which co-hosts
// //!   the raft loop (`Rc<RefCell<RaftNode>>`, hence `!Send`).
// //!
// //! Joining those threads in Drop is plain `std::thread::JoinHandle::join()`;
// //! [`join_grpc_threads`] wraps it in `block_in_place` when the host
// //! runtime is multi-threaded so the parked worker can be replaced while
// //! the join proceeds.
// 
// use log::error;
// use std::future::Future;
// use std::thread;
// use tokio::runtime;
// use tokio::task::LocalSet;
// 
// /// Spawn an OS thread that hosts a private `current_thread` tokio
// /// runtime and drives `fut` to completion. The returned
// /// `thread::JoinHandle` exits when `fut` resolves — for our gRPC
// /// servers, that's when `serve_with_shutdown` resolves after the
// /// owning `Notify` fires.
// ///
// /// `name` is applied to both the OS thread and the runtime's worker
// /// for clean stack traces and `top -H` output.
// pub(crate) fn spawn_tokio_thread<F>(name: &str, fut: F) -> std::io::Result<thread::JoinHandle<()>>
// where
//     F: Future<Output = ()> + Send + 'static,
// {
//     let owned_name = name.to_string();
//     thread::Builder::new()
//         .name(owned_name.clone())
//         .spawn(move || {
//             let rt = runtime::Builder::new_current_thread()
//                 .enable_all()
//                 .thread_name(&owned_name)
//                 .build()
//                 .expect("build dedicated gRPC runtime");
//             rt.block_on(fut);
//         })
// }
// 
// /// Variant of [`spawn_tokio_thread`] that hosts a `tokio::task::LocalSet`
// /// on the dedicated thread, so the future (and any tasks it
// /// `spawn_local`s) can hold `!Send` state — `Rc<RefCell<…>>`,
// /// `LocalSet`-only typestate, etc.
// ///
// /// The future itself is built **inside** the new thread by the
// /// caller-supplied closure, so neither it nor its captures need to be
// /// `Send`. The closure is the only thing that crosses the thread
// /// boundary, and only it must satisfy `Send + 'static`.
// ///
// /// Used for the node-grpc thread, which co-hosts the peer-facing gRPC
// /// server and the raft loop. The raft loop owns
// /// `Rc<RefCell<RaftNode<…>>>` and is `!Send`; running it on this same
// /// LocalSet keeps the raft state machine and the inbound gRPC handlers
// /// on the same OS thread without needing any cross-runtime channel
// /// hops between them.
// pub(crate) fn spawn_local_thread<F, Fut>(
//     name: &str,
//     build: F,
// ) -> std::io::Result<thread::JoinHandle<()>>
// where
//     F: FnOnce() -> Fut + Send + 'static,
//     Fut: Future<Output = ()> + 'static,
// {
//     let owned_name = name.to_string();
//     thread::Builder::new()
//         .name(owned_name.clone())
//         .spawn(move || {
//             let rt = runtime::Builder::new_current_thread()
//                 .enable_all()
//                 .thread_name(&owned_name)
//                 .build()
//                 .expect("build dedicated thread runtime");
//             let local = LocalSet::new();
//             rt.block_on(local.run_until(build()));
//         })
// }
