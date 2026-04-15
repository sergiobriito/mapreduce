#include <iostream>
#include <thread>
#include <chrono>
#include <grpcpp/grpcpp.h>
#include "leader.h"
#include "service.grpc.pb.h"

using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::Status;
using mapreduce::TaskType;
using mapreduce::TaskStatus;
using mapreduce::TaskResult;
using mapreduce::Task;
using mapreduce::GetTaskRequest;
using mapreduce::GetTaskReply;
using mapreduce::FinishTaskRequest;
using mapreduce::FinishTaskReply;
using mapreduce::MapReduceService;

class MapReduceServiceImpl final : public MapReduceService::Service {
public:
    Leader* leader;
    bool done = false;

    MapReduceServiceImpl(const std::string& input_file, int n_chunks, int n_reducers) {
        this->leader = new Leader(n_reducers);
        this->leader->create_chunks(input_file, n_chunks);
    }

    ~MapReduceServiceImpl() {
        delete leader;
    }

    Status GetTask(ServerContext* context, const GetTaskRequest* request, GetTaskReply* reply) override {
        Task task = this->leader->get_task();
        reply->set_worker_id(request->worker_id());
        *reply->mutable_task() = task;
        return Status::OK;
    }

    Status FinishTask(ServerContext* context, const FinishTaskRequest* request, FinishTaskReply* reply) override {
        TaskResult result = request->task_result();
        this->leader->task_completed(true, result);

        if (this->leader->all_maps_done() && this->leader->all_reduces_done()) {
            done = true;
        }

        reply->set_worker_id(request->task_result().worker_id());
        reply->set_message("Task completed");
        return Status::OK;
    }

};

void RunServer(const std::string& input_file, int n_chunks, int n_reducers) {
    std::string server_address("0.0.0.0:50051");
    MapReduceServiceImpl service(input_file, n_chunks, n_reducers);

    ServerBuilder builder;
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);
    
    std::unique_ptr<Server> server(builder.BuildAndStart());
    std::cout << "Server listening on " << server_address << std::endl;

    std::thread monitor([&]() {
        while (true) {
            std::this_thread::sleep_for(std::chrono::milliseconds(500));
            if (service.done) {
                std::cout << "Finished" << std::endl;
                std::this_thread::sleep_for(std::chrono::milliseconds(500));
                server->Shutdown();
                break;
            }
        }
    });

    server->Wait();
    monitor.join();
}

int main(int argc, char* argv[]) {
    std::string input_file = "small_data.txt";
    int n_chunks = 5;
    int n_reducers = 1;

    if (argc > 1) {
        input_file = argv[1];
    }

    if (argc > 2) {
        try {
            n_chunks = std::stoi(argv[2]);
        } catch (...) {
            std::cerr << "n_chunks must be a number" << std::endl;
            return 1;
        }
    }

    if (argc > 3) {
        try {
            n_reducers = std::stoi(argv[3]);
        } catch (...) {
            std::cerr << "n_reducers must be a number" << std::endl;
            return 1;
        }
    }

    RunServer(input_file, n_chunks, n_reducers);
    return 0;
}