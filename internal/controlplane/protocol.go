package controlplane

// AgentProtocolVersion is the control-plane protocol understood by this agent.
// Version 8 enforces scoped logical-job spend grants and emits exact-attempt
// accounting receipts. Reuse requires this version; older agents cannot safely
// ignore a job cap. The version 7 exact-attempt workspace contract is retained.
const AgentProtocolVersion = 8
