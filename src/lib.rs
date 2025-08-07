use async_trait::async_trait;
use futures::{stream::BoxStream, StreamExt};
use std::{
    collections::HashMap,
    result::Result,
    sync::{Arc, Mutex},
};

type City = String;
type Temperature = u64;

#[async_trait]
pub trait Api: Send + Sync + 'static {
    async fn fetch(&self) -> Result<HashMap<City, Temperature>, String>;
    async fn subscribe(&self) -> BoxStream<Result<(City, Temperature), String>>;
}

pub struct StreamCache {
    results: Arc<Mutex<HashMap<String, u64>>>,
}

impl StreamCache {
    pub fn new(api: impl Api) -> Self {
        let instance = Self {
            results: Arc::new(Mutex::new(HashMap::new())),
        };
        instance.update_in_background(api);
        instance
    }

    pub fn get(&self, key: &str) -> Option<u64> {
        // As the call to .expect might panic, we implement a graceful poisoned-mutext handler.
        match self.results.lock() {
            Ok(cache) => cache.get(key).copied(),
            Err(poisoned) => {
                eprintln!("Warning: Cache mutex was poisoned, but data is still accessible");
                let cache = poisoned.into_inner();
                cache.get(key).copied()
            }
        }
    }

    pub fn update_in_background(&self, api: impl Api) {
        // clones results for both tasks
        let results_fetch = Arc::clone(&self.results);
        let results_stream = Arc::clone(&self.results);

        // clones api for both tasks
        let api = Arc::new(api);
        let api_fetch = Arc::clone(&api);
        let api_stream = api;

        tokio::spawn(async move {
            if let Ok(initial_data) = api_fetch.fetch().await {
                // Handle poisoned mutex for fetch operation
                match results_fetch.lock() {
                    Ok(mut cache) => {
                        for (city, temp) in initial_data {
                            cache.entry(city).or_insert(temp);
                        }
                    }
                    Err(poisoned) => {
                        eprintln!(
                            "Warning: Cache mutex poisoned in fetch task, but recovering data"
                        );
                        let mut cache = poisoned.into_inner();
                        for (city, temp) in initial_data {
                            cache.entry(city).or_insert(temp);
                        }
                    }
                }
            }
        });

        tokio::spawn(async move {
            let mut stream = api_stream.subscribe().await;
            while let Some(update_result) = stream.next().await {
                if let Ok((city, temp)) = update_result {
                    // Handle poisoned mutex for stream operation
                    match results_stream.lock() {
                        Ok(mut cache) => {
                            cache.insert(city, temp);
                        }
                        Err(poisoned) => {
                            eprintln!(
                                "Warning: Cache mutex poisoned in stream task, but recovering data"
                            );
                            let mut cache = poisoned.into_inner();
                            cache.insert(city, temp);
                        }
                    }
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;
    use tokio::sync::Notify;
    use tokio::time;

    use futures::{future, stream::select, FutureExt, StreamExt};
    use maplit::hashmap;

    use super::*;

    #[derive(Default)]
    struct TestApi {
        signal: Arc<Notify>,
    }

    #[derive(Default)]
    struct PanicApi {
        signal: Arc<Notify>,
        panic_on_fetch: bool,
    }

    impl PanicApi {
        fn new_with_panic_on_fetch() -> Self {
            Self {
                signal: Arc::new(Notify::new()),
                panic_on_fetch: true,
            }
        }

        fn new_with_success_on_fetch() -> Self {
            Self {
                signal: Arc::new(Notify::new()),
                panic_on_fetch: false,
            }
        }
    }

    #[async_trait]
    impl Api for TestApi {
        async fn fetch(&self) -> Result<HashMap<City, Temperature>, String> {
            // fetch is slow an may get delayed until after we receive the first updates
            self.signal.notified().await;
            Ok(hashmap! {
                "Berlin".to_string() => 29,
                "Paris".to_string() => 31,
            })
        }
        async fn subscribe(&self) -> BoxStream<Result<(City, Temperature), String>> {
            let results = vec![
                Ok(("London".to_string(), 27)),
                Ok(("Paris".to_string(), 32)),
            ];
            select(
                futures::stream::iter(results),
                async {
                    self.signal.notify_one();
                    future::pending().await
                }
                .into_stream(),
            )
            .boxed()
        }
    }
    #[tokio::test]
    async fn works() {
        let cache = StreamCache::new(TestApi::default());

        // Allow cache to update
        time::sleep(Duration::from_millis(100)).await;

        assert_eq!(cache.get("Berlin"), Some(29));
        assert_eq!(cache.get("London"), Some(27));
        assert_eq!(cache.get("Paris"), Some(32));
    }

    #[tokio::test]
    async fn handles_poisoned_mutex_gracefully() {
        use std::thread;

        let cache = StreamCache::new(TestApi::default());

        time::sleep(Duration::from_millis(50)).await;

        assert_eq!(cache.get("London"), Some(27));

        // Create a thread that will panic while holding the mutex
        let cache_clone = cache.results.clone();
        let handle = thread::spawn(move || {
            let mut data = cache_clone.lock().unwrap();
            // Simulate adding some data before panic
            data.insert("TestCity".to_string(), 25);
            // Intentionally panic while holding the lock
            panic!("Simulated panic while holding mutex");
        });

        let _ = handle.join();

        assert_eq!(cache.get("London"), Some(27)); // Original data should still be accessible
        assert_eq!(cache.get("TestCity"), Some(25)); // Data added before panic should be there
        assert_eq!(cache.get("Paris"), Some(32)); // Read other data that was there before
    }

    #[async_trait]
    impl Api for PanicApi {
        async fn fetch(&self) -> Result<HashMap<City, Temperature>, String> {
            if self.panic_on_fetch {
                panic!("Panic in fetch operation");
            }
            self.signal.notified().await;
            Ok(hashmap! {
                "Berlin".to_string() => 29,
            })
        }

        async fn subscribe(&self) -> BoxStream<Result<(City, Temperature), String>> {
            let results = vec![Ok(("London".to_string(), 27))];
            select(
                futures::stream::iter(results),
                async {
                    self.signal.notify_one();
                    future::pending().await
                }
                .into_stream(),
            )
            .boxed()
        }
    }

    #[tokio::test]
    async fn handles_panic_in_background_tasks() {
        let cache = StreamCache::new(PanicApi::new_with_panic_on_fetch());

        time::sleep(Duration::from_millis(100)).await;

        assert_eq!(cache.get("London"), Some(27)); // The stream task should still work
        assert_eq!(cache.get("Berlin"), None); // Berlin should not be present since fetch panicked
    }

    #[tokio::test]
    async fn handles_success_in_background_tasks() {
        let cache = StreamCache::new(PanicApi::new_with_success_on_fetch());

        time::sleep(Duration::from_millis(100)).await;

        assert_eq!(cache.get("London"), Some(27)); // The stream task should still work
        assert_eq!(cache.get("Berlin"), Some(29)); // Berlin is also available
    }
}
