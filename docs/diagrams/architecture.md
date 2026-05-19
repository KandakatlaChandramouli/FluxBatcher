# FluxBatcher Architecture

```mermaid
flowchart LR

    P[Producers]
    D[Dispatcher]

    S1[Shard 1]
    S2[Shard 2]
    SN[Shard N]

    W1[Worker]
    W2[Worker]
    WN[Worker N]

    B[Batch Builder]
    E[Inference Engine]

    P --> D

    D --> S1
    D --> S2
    D --> SN

    S1 --> W1
    S2 --> W2
    SN --> WN

    W1 --> B
    W2 --> B
    WN --> B

    B --> E
