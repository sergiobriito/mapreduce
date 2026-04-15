# Simplified Distributed MapReduce Implementation in C++

A simplified distributed MapReduce system built with C++ and gRPC, featuring a leader worker architecture for processing large datasets in parallel. The system supports pluggable computation tasks (word count, inverted index, etc.) with automatic task distribution and result aggregation.

This project is for study purposes only.
It is designed to demonstrate the core concepts of distributed systems, RPC communication, and the MapReduce programming model.

## Architecture

The system consists of three main components:

- **Leader (Server)**: Orchestrates the MapReduce job, splits data into chunks, assigns tasks, and monitors progress
- **Workers (Clients)**: Execute map and reduce tasks assigned by the leader
- **Protocol Buffers**: Enable communication between leader and workers over the network

## Directory Structure

- **chunks/**: Split input data created during initialization
- **intermediate_files/**: Temporary map outputs (format: `mr-{map_id}-{reducer_id}`)
- **out_reducer_files/**: Final reducer outputs (format: `out-reducer-{reducer_id}.txt`)

## Computation Plugins

### WordCountPlugin
Counts word frequency in the input text, filtering out words with special characters.

Output format: `word: count`

### InvertedIndexPlugin
Creates a reverse mapping from words to document locations.

## Task Flow

```text
       [ Input File ]
              |
              ▼
      +----------------+
      |     Leader     | (1. Split into Chunks)
      +-------+--------+
              |
      ________▼_________________________________
     /   (2. Assign Map Tasks)                  \
    |                                            |
    ▼                                            ▼
+----------+                                +----------+
| Worker A | (3. Map Phase)                 | Worker B |
+----------+                                +----------+
    |                                            |
    +------> (4. Intermediate Files) <-----------+
    |        [mr-X-Y] [mr-X-Y] [mr-X-Y]          |
    |____________________________________________|
              |
      ________▼_________________________________
     /   (5. Assign Reduce Tasks)               \
    |                                            |
    ▼                                            ▼
+----------+                                +----------+
| Worker A | (6. Reduce Phase)              | Worker B |
+----------+                                +----------+
    |                                            |
    ▼                                            ▼
 [ Out-0 ]                                    [ Out-1 ]
          (7. Final Output Aggregation)
```

1.  **Initialization**: Leader creates chunks from the input file.
2.  **Map Phase**: Leader assigns map tasks to available workers.
3.  **Partitioning**: Workers process chunks, emitting intermediate key-value pairs partitioned by reducer ID.
4.  **Intermediate Storage**: Results are stored in `intermediate_files/` using the naming convention `mr-{map_id}-{reducer_id}`.
5.  **Reduce Phase**: Leader assigns reduce tasks once all map tasks are confirmed complete.
6.  **Aggregation**: Workers pull relevant intermediate files and aggregate results by key.
7.  **Finalization**: Final outputs are written to the `out_reducer_files/` directory.

## References

Dean, J., & Ghemawat, S. (2004). *[MapReduce: Simplified Data Processing on Large Clusters](https://research.google.com/archive/mapreduce-osdi04.pdf)*.

Kleppmann, M. (2017). *Designing Data-Intensive Applications: The Big Ideas Behind Reliable, Scalable, and Maintainable Systems*.
