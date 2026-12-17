so basically only two things high level, on top of bigtable:
- multi row transactions
- an observer/notification framework


---

three main packages will do most of the work : storage, oracle, and percolator 


---

internal/config:
one configuration struct for tunable parameters
for example:
  - timestamp oracle settings
  - lock wait/retry settings
  - storage persistence path 
  - background cleanup intervals


internal/storage: for bigtable
store: defines the storage interface and initialises the store 
mvcc: handles multiple timestamped versions of cells and snapshots reads
row: implements atomic operations on individual rows
wal: writes durable mutations to a wal
recovery: reconstructs storage state by replaying wal


internal/percolator: actual percolator paper implementation:
- client.go : initialises percolator and connects storage + oracle 
- transaction.go: transaction lifecycle, start timestamp , state 
- read.go: snapshot reads, visibility checks and handling 
- prewrite.go: writes data and locks during the first phase of 2PC
- commit : second phase of 2PC
- cleanup: resolves abandoned locks by checking the primary 
- recovery: handles transaction recovery and unfinished commits 


---


NOTE: minimal implementation of bigtable only, only enough that we're able to use percolator 

---

for writing prewrites.go, we now have 2 storage options:
ApplyMutations : Atomic batch insertion within one row
ApplyMutationsIf: Atomic conditions check + batch insertion within one row


---

important design decision: 

A transaction can span multiple rows, but our atomic storage primitive only operates on one row.
Therefore, prewrite will acquire locks row by row. If a later row fails, we must roll back locks already acquired. We cannot simply return an error and leave those locks behind.

We'll implement that rollback behavior as part of the prewrite phase rather than leave an incomplete transaction protocol.



---

ApplyMutations() -> insertion only -> (for prewrite: insert provisional data and lock versions)
DeleteVersions () -> deletions only -> (for rollbacks: remove provisional data and locks belonging to an aborted transaction)
ApplyMutationsAndDeleteIf() -> both insertion and deletion atomically (for when commit is done, we need to "insert" a value into write:balance , and remove its lock from lock:balance)


---

the current rollback() deletes the transaction's provisional data and locks. it does NOT write a rollback record into the primary's write column

so that's what we're going to do now, extend rollback() to write a rollback record into the primary's write column

so we're basically extending the existing rollback to now :
- insert a rollback record in the primary's write column 
- remove the primary lock and provisional data 
- remove secondary locks and provisional data

for this, we need to distinguish  a commited write from a rollback write. so we now implement 2 methods, WritePut -- meaning transaction commited and WriteRollBack() -- meaning transaction aborted

---


WAL:

up until now, all of our MVCC data lived in memory. a process crash would lose everything, including commited transactions. so we implement wal
- append mutations to the wal before applying them to memory 
- persist records to disk 
- replay wal on startup to recover from crashes
- handle incomplete or corrupt trailing records


---


Row.maxTimestamp() finds the maximum within one row; Store.MaxTimestamp() finds the maximum across the entire database.
