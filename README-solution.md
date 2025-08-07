# StreamCache Solution Evolution

Here you have a brief explanation about my solution and some assumptions and decisions I took:

- In my first commit, I had some `.expect("poisoned")` calls when locking mutexes, which would panic and crash the entire application if any background task found a poisoned mutex. It's true the existing method `.get()` was already using .expect(), but I decided to remove all calls to avoid any potential panic which might lead to making the cache usable.

- Replacing the `.expect()` with proper `match` statements on `lock()` results to handle both `Ok` and `Err(PoisonError)` cases gracefully. This also leads to using `poisoned.into_inner()` to extract the underlying data from poisoned mutexes, allowing the cache to continue operating even after a panic in one of the background tasks. Besides, the HashMap is designed to be memory-safe. Even if a panic occurs during an operation, the HashMap won't be corrupted.

- I considered this approach reasonable since the assessment goal is to implement a Stream cache to return temperatures for given cities. I assumed that returning temperature values, even potentially outdated values, plus a warning log trace, was better than letting the cache crash. For a cache, having slightly stale or incomplete data is usually acceptable. It's better to serve potentially outdated data than to crash the application.
Given a different context, such as financial  operations, returning the underlying data from poisoned mutexes wouldn't be a reasonable approach. I added some extra unit tests to validate that the data is still accessible even after simulating a panic.
This way, the Stream Cache remains functional and accessible even when individual background tasks fail, following Rust best practices for robust concurrent applications.
