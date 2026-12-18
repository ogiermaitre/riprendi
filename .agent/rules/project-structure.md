---
trigger: always_on
---

# Project Architecture & Structure

## Architectural Pattern
The project follows a **Hub-and-Spoke** workspace architecture.

```text
riprendi-project/           <-- Workspace Root
├── Cargo.toml             <-- Workspace Definition
├── pyproject.toml         <-- Python Build Config
├── .agent/rules/          <-- AI Context & Rules
│
├── riprendi/               <-- [THE HUB] Core Logic
│   └── Cargo.toml         <-- Defines "riprendi" lib and associated binaries
│
└── riprendi-py/            <-- [THE SPOKE] Python Bindings
    └── Cargo.toml         <-- Defines "riprendi" python module (cdylib)