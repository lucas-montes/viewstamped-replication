use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::mpsc::{Receiver, Sender},
    time::{Duration, Instant},
};

#[derive(Debug, Default)]
pub enum Status {
    #[default]
    Normal,
    ViewChange,
    Recovering,
}

#[derive(Debug, Default, Clone)]
pub struct Request<Msg> {
    operation: Msg,
    client_id: ClientId,
    number: u128,
}

impl<Msg> Request<Msg> {
    fn new(operation: Msg, client: ClientId, number: u128) -> Self {
        Self {
            operation,
            client_id: client,
            number,
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct Response<Rsp> {
    view_number: u128,
    client_id: ClientId,
    result: Rsp,
}

type ClientId = u64;

#[derive(Debug, Default)]
pub struct ClientEntry<Rsp> {
    request_number: u128,
    request_result: Option<Response<Rsp>>,
}

impl<Rsp> ClientEntry<Rsp> {
    fn new(request_number: u128) -> Self {
        Self {
            request_number,
            request_result: None,
        }
    }
}

type ClientTable<Rsp> = HashMap<ClientId, ClientEntry<Rsp>>;

#[derive(Debug, Clone)]
struct CommitMessage {
    view_number: u128,
    commit_number: u128,
}

#[derive(Debug, Clone)]
struct EnrichedPrepareMessage<'a, Msg> {
    prepare_message: &'a PrepareMessage<Msg>,
    commit_message: CommitMessage,
}

impl<'a, Msg> EnrichedPrepareMessage<'a, Msg> {
    fn new(
        prepare_message: &'a PrepareMessage<Msg>,
        view_number: u128,
        commit_number: u128,
    ) -> Self {
        Self {
            prepare_message,
            commit_message: CommitMessage {
                view_number,
                commit_number,
            },
        }
    }
}

trait BackupsClient {
    type Msg;
    fn send_prepare_message(
        &self,
        prepare_msg: EnrichedPrepareMessage<Self::Msg>,
    ) -> PrepareOkMessage {
        todo!()
    }

    fn send_commit_message(&self, commit_msg: CommitMessage) {
        todo!()
    }
}

#[derive(Debug)]
struct Peer<C: BackupsClient + std::fmt::Debug> {
    addr: SocketAddr,
    client: C,
}

#[derive(Debug, Default)]
pub struct State<Msg, Rsp, C: BackupsClient + std::fmt::Debug> {
    /// Sorted array containing the ip addressses of each of the replicas
    configuration: Vec<Peer<C>>,
    /// Index in the configuration where this node is
    replica_number: usize,
    view_number: u128,
    status: Status,
    /// Number assigned to the mos recently received request
    op_number: u128,
    /// Array containing op_number entries.
    /// The entries conain the requests that have been received so far in their assigned order.
    log: Vec<Request<Msg>>,
    /// op_number of the most recently committed operation
    commit_number: u128,
    /// This records for each client the number of its most recent request,
    /// plus, if the request has been executed, the result sent for that request.
    client_table: ClientTable<Rsp>,
}

trait Service {
    type Msg;
    type Rsp;
    fn send_message(&self, message: Self::Msg) -> Self::Rsp {
        todo!()
    }
}

#[derive(Debug)]
pub struct PrepareMessage<Msg> {
    view_number: u128,
    message: Request<Msg>,
    // The new op_number set to the request that is responsing to
    op_number: u128,
    commit_number: u128,
}

pub struct PrepareOkMessage {
    view_number: u128,
    op_number: u128,
    replica_number: usize,
}

pub enum PreResponse<Msg, Rsp> {
    Reply(Response<Rsp>),
    Prepare(PrepareMessage<Msg>),
}

#[derive(Debug)]
pub struct Node<
    Msg: Default,
    Rsp: Default,
    S: Service + Default,
    C: Default + std::fmt::Debug + BackupsClient,
> {
    state: State<Msg, Rsp, C>,
    service: S,
    /// The time to wait in between requests to send the commit msg to backups
    commit_timeout: Duration,
    last_commit_sent: Option<Instant>,
    server_channel_tx: Sender<Option<Response<Rsp>>>,
    server_channel_rx: Receiver<Request<Msg>>,
}

impl<
    Msg: Default + Clone,
    Rsp: Default + Clone,
    S: Service<Msg = Msg, Rsp = Rsp> + Default,
    C: Default + std::fmt::Debug + BackupsClient<Msg = Msg>,
> Node<Msg, Rsp, S, C>
{
    pub fn new(
        server_channel_tx: Sender<Option<Response<Rsp>>>,
        server_channel_rx: Receiver<Request<Msg>>,
    ) -> Self {
        Self {
            commit_timeout: Duration::from_secs(3),
            server_channel_tx,
            server_channel_rx,
            last_commit_sent: None,
            state: State::default(),
            service: S::default(),
        }
    }

    fn run(&mut self) {
        loop {
            if let Ok(request) = self.server_channel_rx.try_recv() {
                let response = self.handle_request(request);
                if let Err(err) = self.server_channel_tx.send(response) {
                    eprintln!("{:?}", err);
                };
            };
            if let Some(last_commit) = self.last_commit_sent {
                if last_commit.elapsed() > self.commit_timeout {
                    self.send_commit_message();
                }
            };
        }
    }

    fn new_request(&self, operation: Msg, client: ClientId) -> Request<Msg> {
        let last_request_num = match self.state.client_table.get(&client) {
            Some(entry) => entry.request_number,
            None => 0,
        };
        Request::new(operation, client, last_request_num + 1)
    }

    // In here we asume that is the primary handling this. The primary is the one that createes the
    // prepare message stuff
    // 1. The client has sent a request.
    pub fn handle_request(&mut self, request: Request<Msg>) -> Option<Response<Rsp>> {
        let client_id = request.client_id;
        let prepare_message = self.prepare_message(request)?;
        let result = match prepare_message {
            PreResponse::Reply(msg) => return Some(msg),
            PreResponse::Prepare(msg) => self.send_prepare_message(msg),
        };
        self.state.commit_number += 1;

        let response = Some(Response {
            view_number: self.state.view_number,
            client_id,
            result,
        });
        self.state
            .client_table
            .get_mut(&client_id)
            .expect("why there is no entry?")
            .request_result = response.clone();
        response
    }

    // 6. If no messages have been sent to backups we need to send the commit message from time to
    //    time to keep backups up to date
    fn send_commit_message(&mut self) {
        //TODO: use this function
        let msg = CommitMessage {
            view_number: self.state.view_number,
            commit_number: self.state.commit_number,
        };
        for replica in &self.state.configuration {
            replica.client.send_commit_message(msg.clone());
        }
        todo!()
    }

    fn handle_commit_message(&mut self, commit_msg: CommitMessage) {
        // 7. Handle the commit
        todo!()
    }

    // 5. The primary send the pre_response and waits for the PrepareOk from replicas
    fn send_prepare_message(&mut self, prepare_message: PrepareMessage<Msg>) -> Rsp {
        let min_acceptance = self.state.configuration.len().div_ceil(2);
        let enriched_message = EnrichedPrepareMessage::new(
            &prepare_message,
            self.state.view_number,
            self.state.commit_number,
        );
        for replica in &self.state.configuration {
            let result = replica
                .client
                .send_prepare_message(enriched_message.clone());
        }
        //TODO: check that we receive at least the min number of successful responses
        self.last_commit_sent = Some(Instant::now());
        self.service.send_message(prepare_message.message.operation)
    }

    fn prepare_message(&mut self, request: Request<Msg>) -> Option<PreResponse<Msg, Rsp>> {
        // 2. Check that the number in the request is either larger than the last saved
        let request_number = request.number; // Number given by the client to identify the request
        let client_id = request.client_id;

        // If the request is outdated meaning that the request_numer is lower, but is the latest from the client and has already been
        // executed, meaning that the response is not None in our case. We return the saved response.
        // NOTE: we might want to save the whole PreResponse thing, as we might be waiting for the
        // responses while handling other requests, having it none will hide this information

        if let Some(entry) = self.state.client_table.get(&client_id) {
            if entry.request_number > request_number {
                // outdated request, drop it
                return None;
            }
            //TODO: if the response is none, should we continue? or should we drop the request?
            if entry.request_number == request_number {
                // resend last response if it has already been executed
                return entry.request_result.clone().map(PreResponse::Reply);
            }
        }

        // new valid request, response normaly

        // 3. Advance op_number, save the request in the log, and update the client_table.
        //TODO: check if this plus one is ok or if we need to take it from the request itself
        let op_number = self.state.op_number + 1;
        self.state.op_number = op_number;
        self.state.log.push(request.clone());

        //We add one request to the log so the len should be n + 1. For example, at first the logs'
        //len is 0, the op_number is 0. We add a new entry, the op_number increases to 1 and the
        //logs will contain 1 entry, therefor len == 1
        assert_eq!(
            op_number,
            self.state.log.len() as u128,
            "the op_number should be the same as the len of the logs list"
        );

        let client_entry = ClientEntry::new(request_number); //NOTE: maybe if we keep the response
        //as none without the PreResponse enum we can save the position in the logs to retrieve the
        //request
        self.state.client_table.insert(client_id, client_entry);

        //TODO: check if those values are the correct ones or we need to increment something
        let commit_number = self.state.commit_number;
        let view_number = self.state.view_number;

        let response = PrepareMessage {
            view_number,
            message: request,
            op_number,
            commit_number,
        };
        Some(PreResponse::Prepare(response))
    }

    // This will be handled by all the replicas but the primary
    // 4. Backups procees PREPARE messages in order
    pub fn handle_backup(&mut self, message: PrepareMessage<Msg>) -> PrepareOkMessage {
        // Check that it has all previous logs, if it's not the case asks peers to get the missing
        // logs and be up to date to be able to proceed
        let num_logs = self.state.log.len() as u128;
        match num_logs.cmp(&message.op_number) {
            std::cmp::Ordering::Less => self.request_state_transfer(),
            std::cmp::Ordering::Equal => (),
            std::cmp::Ordering::Greater => unreachable!(
                "if the logs contain more entries that the op_number of the current request something went wrong"
            ),
        };

        let request_number = message.message.number;
        let client_id = message.message.client_id;
        //TODO: check if this plus one is ok or if we need to take it from the request itself
        let op_number = self.state.op_number + 1;
        self.state.op_number = op_number;

        self.state.log.push(message.message.clone());

        assert_eq!(
            op_number,
            self.state.log.len() as u128,
            "the op_number should be the same as the len of the logs list"
        );
        let client_entry = ClientEntry::new(request_number); //NOTE: maybe if we keep the response
        //as none without the PreResponse enum we can save the position in the logs to retrieve the
        //request
        self.state.client_table.insert(client_id, client_entry);

        //TODO: check if those values are the correct ones or we need to increment something
        PrepareOkMessage {
            view_number: self.state.view_number,
            op_number,
            replica_number: self.state.replica_number,
        }
    }

    fn request_state_transfer(&mut self) {}
}
