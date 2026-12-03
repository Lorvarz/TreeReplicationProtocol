# Tree Replication Protocol

This repo holds a Rust implementation of a distributed service protocol where the servers self-organize into a tree structure for replication. The client sends requests to the server, who orders them and forwards them down the branches of the tree. The protocol repairs crashes in the tree structure automatically, reorganizing the nodes as needed.

To try it, follow the [local walkthrough](docs/implementation-reference.md#run-locally). You’ll start three servers on your machine, add to a shared counter, and read the new value with the client.

## Documentation

- [Protocol definition](Tree-Protocol%20Definition.md): How the tree forms, handles requests, and repairs broken branches.
- [Implementation reference](docs/implementation-reference.md): Configuration, command-line options, and the limits of the current implementation.
- [Tamias integration](integrations/tamias/README.md): Launch instructions and message formats for testbench developers.
