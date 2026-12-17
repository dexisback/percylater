package tests

//integration test for testing transactional consistency using the classic percolator bank transafer scenario
// - Account A starts with 100.
// - Account B starts with 50.
// - Transfer 30 from A to B.
// - Verify A = 70 and B = 80.
// - Verify total balance remains 150.
