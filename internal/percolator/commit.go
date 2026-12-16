// gonna implement commit()
package percolator

//this does:
//obtains a fresh commitTS from the timestamp oracle
// write the primary's commit record and remove its lock atomically
// commit secondary cells afterwards by writing their commit records and removing their locks
