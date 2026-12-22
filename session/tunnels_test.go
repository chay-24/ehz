package session

import "testing"

func TestBrokerPod(t *testing.T) {
	tests := []struct {
		addr    string
		pod     string
		port    int
		wantErr bool
	}{
		{addr: "my-cluster-kafka-1.my-cluster-kafka-brokers.kafka.svc:9092", pod: "my-cluster-kafka-1", port: 9092},
		{addr: "my-cluster-pool-a-2.my-cluster-kafka-brokers.kafka.svc.cluster.local:9093", pod: "my-cluster-pool-a-2", port: 9093},
		{addr: "broker-0:9092", pod: "broker-0", port: 9092},
		{addr: "10.128.2.14:9092", wantErr: true},
		{addr: "no-port", wantErr: true},
		{addr: "host:abc", wantErr: true},
	}

	for _, tt := range tests {
		pod, port, err := brokerPod(tt.addr)
		if tt.wantErr {
			if err == nil {
				t.Errorf("brokerPod(%q): want error, got pod %q port %d", tt.addr, pod, port)
			}

			continue
		}

		if err != nil {
			t.Errorf("brokerPod(%q): unexpected error: %v", tt.addr, err)

			continue
		}

		if pod != tt.pod || port != tt.port {
			t.Errorf("brokerPod(%q) = %q, %d; want %q, %d", tt.addr, pod, port, tt.pod, tt.port)
		}
	}
}
