use crate::node::{Request, Response};

pub struct Server;

impl Server {
    pub fn handle_request<T, Rsp>(request: Request<T>) -> Response<Rsp> {
        todo!()
    }
}
