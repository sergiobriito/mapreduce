#ifndef WORKER_H
#define WORKER_H

#include <iostream>
#include <fstream>
#include <string>
#include "service.pb.h"
#include "service.grpc.pb.h"
#include "service.grpc.pb.h"

using mapreduce::TaskType;
using mapreduce::TaskStatus;
using mapreduce::TaskResult;
using mapreduce::Task;

const std::string INTERMEDIATE_FILES_FOLDER = "intermediate_files";
const std::string OUT_REDUCER_FILES_FOLDER = "out_reducer_files";

class MapReducePlugin {
public:
    virtual ~MapReducePlugin() {}

    virtual std::vector<std::pair<std::string, std::string>> Map(const std::string& key, const std::string& value) = 0;

    virtual std::string Reduce(const std::string& key, const std::vector<std::string>& values) = 0;
};

TaskResult map_task(const Task& task, MapReducePlugin& plugin) {
    TaskResult result;
    result.set_task_id(task.task_id());
    result.set_type(TaskType::MAP);

    try {
        std::ifstream file(task.chunk_path());
        if (!file.is_open()) {
            throw std::runtime_error("Could not open chunk");
        }

        std::string content((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
        auto kvs = plugin.Map(task.chunk_path(), content);

        std::vector<std::vector<std::pair<std::string, std::string>>> buckets(task.n_reducers());
        for (const auto& kv : kvs) {
            size_t reducer_id = std::hash<std::string>{}(kv.first) % task.n_reducers();
            buckets[reducer_id].push_back(kv);
        }

        for (int i = 0; i < task.n_reducers(); i++) {
            if (buckets[i].empty()) { 
                continue;
            }

            std::string out_name = INTERMEDIATE_FILES_FOLDER + "/mr-" + std::to_string(task.task_id()) + "-" + std::to_string(i);
            
            std::ofstream out_file(out_name);
            for (const auto& kv : buckets[i]) {
                out_file << kv.first << " " << kv.second << "\n";
            }
            out_file.close();
            
            result.add_intermediate_files(out_name);
        }

        result.set_status(TaskStatus::COMPLETED);
    } catch (const std::exception& e) {
        result.set_status(TaskStatus::FAILED);
    }

    return result;
}

TaskResult reduce_task(const Task& task, MapReducePlugin& plugin) {
    TaskResult result;
    result.set_task_id(task.task_id());
    result.set_type(TaskType::REDUCE);

    try {
        std::map<std::string, std::vector<std::string>> intermediate_data;

        for (const std::string& filepath : task.intermediate_files()) {
            std::ifstream file(filepath);
            if (!file.is_open()) {
                continue; 
            }

            std::string key, value;
            while (file >> key >> value) {
                intermediate_data[key].push_back(value);
            }
            file.close();
        }

        std::string out_name = OUT_REDUCER_FILES_FOLDER + "/out-reducer-" + std::to_string(task.task_id()) + ".txt";
        std::ofstream out_file(out_name);
        if (!out_file.is_open()) {
            throw std::runtime_error("Could not create output file");
        }

        for (auto const& [key, values] : intermediate_data) {
            std::string reduced_value = plugin.Reduce(key, values);
            out_file << key << ": " << reduced_value << "\n";
        }

        out_file.close();

        result.set_status(TaskStatus::COMPLETED);
    } catch (...) {
        result.set_status(TaskStatus::FAILED);
    }

    return result;
}

#endif // WORKER_H