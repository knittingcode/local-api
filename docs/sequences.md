# Lifecycle sequences

## Plugin registration

```mermaid
sequenceDiagram
    participant E as Engine
    participant P as Approved worker
    participant R as Registry
    E->>P: Spawn with private inherited channel
    P->>E: hello
    E->>E: Verify launch identity and select wire version
    E->>P: welcome
    P->>E: register contract digest and active subset
    E->>E: Verify digest, declarations and approval
    alt Valid registration
        E-->>P: Queue registered
        E->>R: Atomically publish session snapshot
    else Denied registration
        E-->>P: fatal and channel close
    end
```

## HTTP request routing

```mermaid
sequenceDiagram
    participant C as HTTP client
    participant E as Engine
    participant P as Worker
    C->>E: Authorized HTTP request
    E->>E: Authenticate, resolve scope and validate input
    E->>P: invoke with ID and remaining budget
    alt Valid result within budget
        P-->>E: result
        E->>E: Validate against captured contract
        E-->>C: Declared response
    else Deadline elapsed
        E-->>C: 504 Problem Details
        E-->>P: Best-effort cancel
    end
```

## Event publication

```mermaid
sequenceDiagram
    participant C as HTTP client
    participant E as Event broker
    participant P as Worker
    C->>E: GET events with topic and bearer
    E->>E: Check topic and subscription scope
    E-->>C: SSE stream
    P->>E: publish topic and JSON data
    E->>E: Validate session, topic, schema and quota
    alt Subscriber authorized and queue has space
        E-->>C: SSE notification
    else Grant revoked or queue full
        E-->>C: Close stream
    end
```

## Disconnection and reconnection

```mermaid
sequenceDiagram
    participant C as HTTP client
    participant E as Supervisor and dispatcher
    participant P as Worker
    E->>P: ping
    Note over E,P: EOF or pong deadline
    E->>E: Withdraw generation and tear down worker
    E-->>C: Fail pending calls and close impacted streams
    C->>E: New authorized request
    E-->>C: 503 while offline
    E->>P: Relaunch after backoff with new channel
    P->>E: hello, then register after welcome
    E-->>P: registered
    E->>E: Publish fresh generation
    C->>E: New invocation or subscription
```

## Installation and upgrade

```mermaid
sequenceDiagram
    participant O as Operator
    participant E as Installer and engine
    participant D as Version and state store
    participant P as Candidate worker
    O->>E: Request install or upgrade
    E->>E: Verify metadata, artifact and approval
    E->>D: Stage immutable artifact and journal intent
    E->>E: Gate dispatch and drain old worker
    E->>D: Copy state for candidate
    E->>P: Launch and validate registration
    alt Ready
        E->>D: Commit artifact and state pointer
        E-->>P: Queue registered
        E->>E: Publish new snapshot and retire old worker
        E-->>O: Report active digest
    else Failed before commit
        E->>D: Discard staged state
        E->>E: Restore previous admission if installed
        E-->>O: Report failure
    end
```
