---
trigger: always_on
---

# Project Architecture & Structure

## Architectural Pattern
The project follows a **Hub-and-Spoke** workspace architecture.

```text
reprise-project/           <-- Workspace Root
├── Cargo.toml             <-- Workspace Definition
├── pyproject.toml         <-- Python Build Config
├── .agent/rules/          <-- AI Context & Rules
│
├── reprise/               <-- [THE HUB] Core Logic
│   └── Cargo.toml         <-- Defines "reprise" lib and associated binaries
│
└── reprise-py/            <-- [THE SPOKE] Python Bindings
    └── Cargo.toml         <-- Defines "reprise" python module (cdylib)