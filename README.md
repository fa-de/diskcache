# diskcache

A persistent LRU-like Key-Value cache based on bloom filters ([ofilter](https://gitlab.com/liberecofr/ofilter)) and [fjall](https://github.com/fjall-rs/fjall).

Example usage:

```rust
fn example() {
    let path = std::env::temp_dir().join("cache");
    std::fs::create_dir_all(&path).unwrap();

    // Create a database
    let db = Store::open_temporary(&path.to_string_lossy(), 10).unwrap();

    // Store an item
    db.set("item1", &vec![1, 2, 3]);

    // Load the item
    let value = db.get("item1");

    assert_eq!(value, Some(vec![1, 2, 3].into()));
    
    std::fs::remove_dir_all(&path).unwrap();
}
```

Published under the [MIT LICENSE](LICENSE.md)