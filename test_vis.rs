struct Foo { x: i32 }
mod child {
    use super::Foo;
    impl Foo {
        fn test(&self) -> i32 { self.x }
    }
}
fn main() {}
