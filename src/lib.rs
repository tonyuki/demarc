//! demarc — receiver and protocol-adapter layer for FreeSWITCH audio.
//!
//! FreeSWITCH's `mod_audio_stream` / `mod_audio_fork` are the *sender*: they push a call's
//! raw L16 PCM to one WebSocket URL and stop. demarc is the *receiver*: it catches that
//! stream, translates it into what the real downstream speaks (a file, a raw WebSocket,
//! Deepgram, OpenAI Realtime, fixed-length HTTP uploads), buffers each call independently
//! with an explicit backpressure policy, reconnects to downstreams with backoff, fans out,
//! and exposes metrics — in its own process, so nothing here can stall the switch.
//!
//! See ARCHITECTURE.md for the design contract this crate implements.

pub mod access;
pub mod adapter;
pub mod backoff;
pub mod buffer;
pub mod config;
pub mod errclass;
pub mod health;
pub mod logthrottle;
pub mod protocol;
pub mod server;
pub mod session;
pub mod telemetry;
