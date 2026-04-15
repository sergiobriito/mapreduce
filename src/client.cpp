#include <iostream>
#include <memory>
#include <string>
#include <grpcpp/grpcpp.h>
#include "worker.h"
#include "word_count.h"
#include "inverted_index.h"

using grpc::Channel;
using grpc::ClientContext;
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

class MapReduceServiceClient {
public:
  MapReduceServiceClient(std::shared_ptr<Channel> channel) : stub_(MapReduceService::NewStub(channel)) {}

  Task get_task(const std::string& worker_id) {
    GetTaskRequest request;
    request.set_worker_id(worker_id);

    GetTaskReply reply;
    ClientContext context;

    Status status = stub_->GetTask(&context, request, &reply);
    if (!status.ok()) {
      std::cerr << "GetTask RPC failed: " << status.error_message() << std::endl;
      Task task;
      task.set_type(TaskType::WAIT);
      return task;   
    }
    
    return reply.task();
  }

  std::string finish_task(const TaskResult& task_result) {
    FinishTaskRequest request;
    *request.mutable_task_result() = task_result;

    FinishTaskReply reply;
    ClientContext context;

    Status status = stub_->FinishTask(&context, request, &reply);
    if (!status.ok()) {
      std::cerr << "FinishTask RPC failed: " << status.error_message() << std::endl;
      return "RPC failed";   
    }

    return reply.message();
  }

private:
  std::unique_ptr<MapReduceService::Stub> stub_;
};

MapReducePlugin* get_plugin(const std::string& plugin_op) {
  if (plugin_op == "word_count") {
      return new WordCountPlugin();
  } else if (plugin_op == "inverted_index") {
      return new InvertedIndexPlugin();
  }

  return new WordCountPlugin();
}

int main(int argc, char* argv[]) {
  MapReduceServiceClient client(grpc::CreateChannel("localhost:50051", grpc::InsecureChannelCredentials()));
  std::string worker_id = "worker_" + std::to_string(getpid());
  std::string plugin_op = "word_count";

  if (argc > 1) {
      plugin_op = argv[1];
  }

  while (true) {
      Task task = client.get_task(worker_id);
      
      if (task.type() == TaskType::TERMINATE) {
          break;
      }

      if (task.type() == TaskType::WAIT) {
          std::this_thread::sleep_for(std::chrono::milliseconds(100));
          continue; 
      }

      MapReducePlugin* plugin = get_plugin(plugin_op);

      if (task.type() == TaskType::MAP) {
          std::cout << worker_id << " processing Map ID: " << task.task_id() << std::endl;
          TaskResult res = map_task(task, *plugin);
          client.finish_task(res);
      } 

      else if (task.type() == TaskType::REDUCE) {
          std::cout << worker_id << " processing Reduce ID: " << task.task_id() << std::endl;
          TaskResult res = reduce_task(task, *plugin);
          client.finish_task(res);
      }
  }

  return 0;
}