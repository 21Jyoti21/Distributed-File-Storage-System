import grpc

channel = grpc.insecure_channel('localhost:3000')
try:
    grpc.channel_ready_future(channel).result(timeout=5)
    print("Cluster reachable")
except grpc.FutureTimeoutError:
    print("Cluster NOT reachable")
