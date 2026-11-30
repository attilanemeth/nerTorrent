use bytes::{Bytes, BytesMut};
use nt_core::{Bitfield, BlockRef};
use nt_metainfo::Metainfo;
use nt_wire::{Decoder, ExtendedHandshake, Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

pub struct Seeder {
    socket: TcpStream,
    buffer: BytesMut,
    decoder: Decoder,
}

impl Seeder {
    pub async fn accept(listener: &TcpListener, meta: &Metainfo, reqq: u32) -> Self {
        Self::accept_with_pieces(listener, meta, reqq, &Bitfield::full(meta.num_pieces())).await
    }

    pub async fn accept_with_pieces(
        listener: &TcpListener,
        meta: &Metainfo,
        reqq: u32,
        pieces: &Bitfield,
    ) -> Self {
        let (socket, _) = listener.accept().await.unwrap();
        let mut peer = Self {
            socket,
            buffer: BytesMut::new(),
            decoder: Decoder::for_pieces(meta.num_pieces()),
        };
        let handshake = loop {
            if let Some(handshake) = Handshake::decode(&mut peer.buffer).unwrap() {
                break handshake;
            }
            assert_ne!(peer.socket.read_buf(&mut peer.buffer).await.unwrap(), 0);
        };
        assert_eq!(handshake.info_hash, meta.info_hash.wire_id());
        assert!(handshake.reserved.extension_protocol());
        let ours = Handshake {
            reserved: Reserved::NONE.with_extension_protocol(true),
            info_hash: handshake.info_hash,
            peer_id: nt_session::generate_peer_id(),
        };
        let extensions = ExtendedHandshake {
            reqq: Some(reqq),
            ..ExtendedHandshake::default()
        };
        let mut out = BytesMut::from(&ours.to_bytes()[..]);
        encode(&Message::bitfield(pieces), &mut out);
        encode(&extensions.to_message(), &mut out);
        encode(&Message::Unchoke, &mut out);
        peer.socket.write_all(&out).await.unwrap();
        peer
    }

    pub async fn request(&mut self) -> Option<BlockRef> {
        while let Some(message) = self.receive().await {
            if let Message::Request(block) = message {
                return Some(block);
            }
        }
        None
    }

    pub async fn receive(&mut self) -> Option<Message> {
        loop {
            if let Some(message) = self.decoder.decode(&mut self.buffer).unwrap() {
                return Some(message);
            }
            if self.socket.read_buf(&mut self.buffer).await.unwrap() == 0 {
                return None;
            }
        }
    }

    pub async fn send_block(&mut self, block: BlockRef, payload: &Bytes, piece_len: usize) {
        let start = block.piece.0 as usize * piece_len + block.offset as usize;
        self.send_message(Message::Piece {
            piece: block.piece,
            offset: block.offset,
            data: payload.slice(start..start + block.len as usize),
        })
        .await;
    }

    pub async fn send_message(&mut self, message: Message) {
        let mut out = BytesMut::new();
        encode(&message, &mut out);
        self.socket.write_all(&out).await.unwrap();
    }
}
