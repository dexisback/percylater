// instead of overwriting a cell whenever its value changes , we retain multiple versions
// each associated with a timestamp
package storage

type Version struct {
	Timestamp uint64
	Value     []byte
}

//TODO:🥰 🥰🥰 only defined the version structure for now, NOT version insertion , version ordering, snapshot reads, conflict detection
