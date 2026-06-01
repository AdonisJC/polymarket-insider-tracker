# Security Notes

This repository is sanitized for source publication.

Do not commit:

- wallet mnemonic phrases or private keys
- CLOB API key, secret, or passphrase
- RPC provider keys
- dashboard admin tokens
- VPS IP addresses, Tailscale IPs, hostnames, or user passwords
- live ledgers, SQLite caches, trade-state files, or account snapshots

Use `env.example` as the only committed environment template.
