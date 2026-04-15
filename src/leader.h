#ifndef LEADER_H
#define LEADER_H

#include <iostream>
#include <vector>
#include <filesystem>
#include <fstream>
#include <string>
#include <mutex>
#include <map>
#include <unordered_map>
#include <grpcpp/grpcpp.h>
#include "service.grpc.pb.h"

using mapreduce::TaskType;
using mapreduce::TaskStatus;
using mapreduce::TaskResult;
using mapreduce::Task;
using mapreduce::GetTaskRequest;
using mapreduce::GetTaskReply;
using mapreduce::FinishTaskRequest;
using mapreduce::FinishTaskReply;

namespace fs = std::filesystem;

const std::string CHUNKS_FOLDER = "chunks";
const std::string INTERMEDIATE_FILES_FOLDER = "intermediate_files";
const std::string OUT_REDUCER_FILES_FOLDER = "out_reducer_files";

enum class ReduceStatus { 
    UNPROCESSED, 
    IN_PROGRESS, 
    COMPLETED 
};

enum class ChunkStatus {
    UNPROCESSED,
    IN_PROGRESS,
    PROCESSED
};

struct Chunk {
    int id;
    std::string path;
    ChunkStatus status;
};

class Leader {
public:
    int n_reducers;
    size_t completed_maps = 0;
    int completed_reduces = 0;
    std::mutex mtx;
    std::unordered_map<int, Chunk> chunks;
    std::vector<ReduceStatus> reduce_status; 
    std::unordered_map<int, std::vector<std::string>> intermediate_files;

    Leader(int n_reducers) : n_reducers(n_reducers){
        reduce_status.resize(n_reducers, ReduceStatus::UNPROCESSED);
        clean_files();
    }

    void create_chunks(const std::string& input_path, int n_chunks) {
        std::ifstream infile(input_path);
        if (!infile.is_open()) {
            return;
        }

        if (fs::exists(CHUNKS_FOLDER)) {
            fs::remove_all(CHUNKS_FOLDER);
        }

        fs::create_directories(CHUNKS_FOLDER);

        uintmax_t total_size = fs::file_size(input_path);
        uintmax_t target_chunk_size = total_size / n_chunks;

        std::string word;
        int current_chunk_id = 0;
        uintmax_t current_chunk_bytes = 0;
        
        auto get_path = [&](int id) { 
            return CHUNKS_FOLDER + "/chunk_" + std::to_string(id) + ".txt"; 
        };

        std::ofstream outfile(get_path(current_chunk_id));

        while (infile >> word) {
            std::string to_write = word + " ";
            outfile << to_write;
            current_chunk_bytes += to_write.length();

            if (current_chunk_bytes >= target_chunk_size && current_chunk_id < n_chunks - 1) {
                outfile.close();
                current_chunk_id++;
                current_chunk_bytes = 0;
                outfile.open(get_path(current_chunk_id));
            }
        }
        
        outfile.close();
        infile.close();

        int actual_chunks_created = current_chunk_id + 1;
        chunks.clear();
        completed_maps = 0;

        for (int i = 0; i < actual_chunks_created; ++i) {
            Chunk chunk;
            chunk.id = i;
            chunk.path = get_path(i);
            chunk.status = ChunkStatus::UNPROCESSED;
            chunks[i] = chunk;
        }
    }
    
    Task get_task() {
        std::lock_guard<std::mutex> lock(mtx);

        Task task;

        // MAP
        for (auto& [id, chunk] : chunks) {
            if (chunk.status == ChunkStatus::UNPROCESSED) {
                chunk.status = ChunkStatus::IN_PROGRESS;
                task.set_type(TaskType::MAP);
                task.set_task_id(id);
                task.set_chunk_path(chunk.path);
                task.set_n_reducers(n_reducers);
                return task;
            }
        }

        if (!all_maps_done()) {
            task.set_type(TaskType::WAIT);
            return task;
        }

        // REDUCE
        for (int i = 0; i < n_reducers; i++) {
            if (reduce_status[i] == ReduceStatus::UNPROCESSED) {
                reduce_status[i] = ReduceStatus::IN_PROGRESS;
                
                task.set_type(TaskType::REDUCE);
                task.set_task_id(i);
                
                for (auto const& [map_id, _] : intermediate_files) {
                    task.add_intermediate_files(INTERMEDIATE_FILES_FOLDER + "/mr-" + std::to_string(map_id) + "-" + std::to_string(i));
                }

                return task;
            }
        }

        if (all_reduces_done()) {
            task.set_type(TaskType::TERMINATE);
            return task;
        }

        task.set_type(TaskType::WAIT);
        return task;
    }

    void task_completed(bool log_progress, const TaskResult& result) {
        std::lock_guard<std::mutex> lock(mtx);

        if (result.type() == TaskType::MAP) {
            auto it = chunks.find(result.task_id());
            if (it != chunks.end() && it->second.status != ChunkStatus::PROCESSED) {
                if (result.status() == TaskStatus::FAILED) {
                    it->second.status = ChunkStatus::UNPROCESSED;
                    if (log_progress) {
                        std::cout << "Map ID: " << result.task_id() << " failed.\n";
                    }
                    return;
                }

                it->second.status = ChunkStatus::PROCESSED;

                auto intermediate_files_proto = result.intermediate_files();
                intermediate_files[result.task_id()] = std::vector<std::string>(
                    intermediate_files_proto.begin(), 
                    intermediate_files_proto.end()
                );

                completed_maps++;
                if (log_progress) {
                    std::cout << "Progress: " << completed_maps << "/" << chunks.size() << " maps done.\n";
                }
            }
        }else if (result.type() == TaskType::REDUCE) {
            if (reduce_status[result.task_id()] != ReduceStatus::COMPLETED) {
                reduce_status[result.task_id()] = ReduceStatus::COMPLETED;
                completed_reduces++;
                if (log_progress) {
                    std::cout << "Reduce Progress: " << completed_reduces << "/" << n_reducers << " done.\n";
                }
            }
        }
    }

    bool all_maps_done() {
        return completed_maps == chunks.size();
    }

    bool all_reduces_done() {
        return completed_reduces == n_reducers;
    }

    void clean_files() {
        if (fs::exists(CHUNKS_FOLDER)) {
            fs::remove_all(CHUNKS_FOLDER);
        }
        fs::create_directories(CHUNKS_FOLDER);
        
        if (fs::exists(INTERMEDIATE_FILES_FOLDER)) {
            fs::remove_all(INTERMEDIATE_FILES_FOLDER);
        }
        fs::create_directories(INTERMEDIATE_FILES_FOLDER);

        if (fs::exists(OUT_REDUCER_FILES_FOLDER)) {
            fs::remove_all(OUT_REDUCER_FILES_FOLDER);
        }
        fs::create_directories(OUT_REDUCER_FILES_FOLDER);
    }
};

#endif // LEADER_H