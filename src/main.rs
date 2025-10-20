use std::collections::VecDeque;
use std::error::Error;
use std::fmt::Display;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};
use std::thread;
use std::time::{Duration, Instant};

type BoxFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

struct Task {
    future: Mutex<Option<BoxFuture>>,
    ready_queue: Arc<Mutex<VecDeque<Arc<Task>>>>,
    queued: AtomicBool,
}

impl Task {
    fn wake_by_ref(self: &Arc<Self>) {
        let already = self.queued.swap(true, Ordering::SeqCst);

        if !already {
            let mut q = self.ready_queue.lock().unwrap();
            q.push_back(self.clone());
        }
    }

    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
}

fn waker_from_task(task: &Arc<Task>) -> Waker {
    unsafe fn raw_clone(data: *const ()) -> RawWaker {
        unsafe {
            let arc = Arc::<Task>::from_raw(data as *const Task);
            let arc_clone = arc.clone();

            let _ = Arc::into_raw(arc);
            RawWaker::new(Arc::into_raw(arc_clone) as *const (), &VTABLE)
        }
    }

    unsafe fn raw_wake(data: *const ()) {
        unsafe {
            let arc = Arc::<Task>::from_raw(data as *const Task);
            arc.wake();
        }
    }

    unsafe fn raw_wake_by_ref(data: *const ()) {
        unsafe {
            let arc = Arc::<Task>::from_raw(data as *const Task);
            arc.wake_by_ref();
            let _ = Arc::into_raw(arc);
        }
    }

    unsafe fn raw_drop(data: *const ()) {
        unsafe {
            let _ = Arc::<Task>::from_raw(data as *const Task);
        }
    }

    static VTABLE: RawWakerVTable =
        RawWakerVTable::new(raw_clone, raw_wake, raw_wake_by_ref, raw_drop);

    let ptr = Arc::into_raw(task.clone()) as *const ();
    let raw = RawWaker::new(ptr, &VTABLE);
    unsafe { Waker::from_raw(raw) }
}

#[derive(Clone)]
struct SimpleExecutor {
    ready_queue: Arc<Mutex<VecDeque<Arc<Task>>>>,
    shutdown: Arc<AtomicBool>,
}

impl SimpleExecutor {
    fn new() -> Self {
        SimpleExecutor {
            ready_queue: Arc::new(Mutex::new(VecDeque::new())),
            shutdown: Arc::new(AtomicBool::new(false)),
        }
    }

    fn shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }

    fn spawn(&self, fut: impl Future<Output = ()> + Send + 'static) {
        let task = Arc::new(Task {
            future: Mutex::new(Some(Box::pin(fut))),
            ready_queue: self.ready_queue.clone(),
            queued: AtomicBool::new(false),
        });

        {
            let mut q = self.ready_queue.lock().unwrap();
            task.queued.store(true, Ordering::SeqCst);
            q.push_back(task);
        }
    }

    fn run(&self) {
        loop {
            if self.shutdown.load(Ordering::SeqCst) {
                break;
            }
            let task_opt = { self.ready_queue.lock().unwrap().pop_front() };

            if let Some(task) = task_opt {
                task.queued.store(false, Ordering::SeqCst);

                let maybe_fut = task.future.lock().unwrap().take();
                if let Some(mut fut) = maybe_fut {
                    let waker = waker_from_task(&task);
                    let mut cx = Context::from_waker(&waker);

                    match fut.as_mut().poll(&mut cx) {
                        Poll::Ready(()) => {}
                        Poll::Pending => {
                            *task.future.lock().unwrap() = Some(fut);
                        }
                    }
                }
            } else {
                let has_pending = Arc::strong_count(&self.ready_queue) > 1;
                if !has_pending {
                    break;
                }

                thread::sleep(Duration::from_millis(10));
            }
        }
    }
}

struct TimerFuture {
    shared_state: Arc<Mutex<SharedState>>,
}

struct SharedState {
    completed: bool,
    waker: Option<Waker>,
    deadline: Instant,
}

impl TimerFuture {
    fn new(duration: Duration) -> Self {
        let shared_state = Arc::new(Mutex::new(SharedState {
            completed: false,
            waker: None,
            deadline: Instant::now() + duration,
        }));

        let thread_shared = shared_state.clone();
        thread::sleep(duration);
        let mut state = thread_shared.lock().unwrap();
        state.completed = true;
        if let Some(w) = state.waker.take() {
            w.wake();
        }

        TimerFuture { shared_state }
    }
}

impl Future for TimerFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.shared_state.lock().unwrap();

        if state.deadline < Instant::now() {
            return Poll::Ready(());
        }

        if state.completed {
            Poll::Ready(())
        } else {
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

struct Worker {
    handler: thread::JoinHandle<()>,
}

impl Worker {
    fn new(receiver: Arc<Mutex<Receiver<Job>>>) -> Worker {
        let builder = thread::Builder::new();

        let handler = builder.spawn(move || {
            loop {
                let message = receiver.lock().unwrap().recv();

                match message {
                    Ok(job) => job(),
                    Err(_) => break,
                }
            }
        });

        Worker {
            handler: handler.unwrap(),
        }
    }
}

struct ThreadPool {
    workers: Vec<Worker>,
    sender: Option<Sender<Job>>,
}

impl ThreadPool {
    fn new(threads: u8) -> Self {
        assert!(threads > 0);
        let (sender, receiver) = channel();

        let receiver = Arc::new(Mutex::new(receiver));

        let mut workers = Vec::with_capacity(threads as usize);
        for _ in 0..threads {
            workers.push(Worker::new(Arc::clone(&receiver)));
        }

        ThreadPool {
            workers: workers,
            sender: Some(sender),
        }
    }

    fn build(number: u8) -> Result<Self, ThreadPoolErrors> {
        if number <= 0 {
            return Err(ThreadPoolErrors::InvalidSize);
        }

        Ok(ThreadPool::new(number))
    }

    fn execute<T>(&self, f: T)
    where
        T: FnOnce() + Send + 'static,
    {
        let job = Box::new(f);

        self.sender.as_ref().unwrap().send(job).unwrap();
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        drop(self.sender.take());

        for worker in &mut self.workers.drain(..) {
            worker.handler.join().unwrap()
        }
    }
}

type Job = Box<dyn FnOnce() + Send + 'static>;

#[derive(Debug)]
enum ThreadPoolErrors {
    InvalidSize,
}

impl Display for ThreadPoolErrors {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidSize => write!(f, "Invalid Thread Size"),
        }
    }
}
impl Error for ThreadPoolErrors {}

fn main() {
    let threads = ThreadPool::build(4).unwrap();
    let ex = SimpleExecutor::new();
    let ex1 = SimpleExecutor::new();

    threads.execute(move || {
        ex.spawn(async {
            println!("Task1: waiting 2s...");
            TimerFuture::new(Duration::from_secs(2)).await;
            println!("Task1: done");
        });

        ex.run();
        ex.shutdown();
    });

    threads.execute(move || {
        ex1.spawn(async {
            println!("Task2: waiting 1s...");
            TimerFuture::new(Duration::from_secs(1)).await;
            println!("Task2: done");
        });

        ex1.run();
        ex1.shutdown();
    });
}
