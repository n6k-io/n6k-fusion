#[derive(Default)]
pub struct Core;

impl Core {
    pub fn new() -> Self {
        Self
    }

    pub fn receive(&mut self, _frame: &[u8]) -> Vec<Vec<u8>> {
        Vec::new()
    }
}
