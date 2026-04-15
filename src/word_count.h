#ifndef WORD_COUNT_H
#define WORD_COUNT_H

#include <iostream>
#include <fstream>
#include <string>
#include <sstream>
#include <vector>
#include <map>
#include "worker.h"

class WordCountPlugin : public MapReducePlugin {
public:
    std::vector<std::pair<std::string, std::string>> Map(const std::string& key, const std::string& value) override {
        std::vector<std::pair<std::string, std::string>> res;
        std::string word;
        std::stringstream ss(value);
        while (ss >> word) {
            if (!HasSpecialChar(word)) {
                res.push_back({word, "1"});
            }
        }
        return res;
    }

    std::string Reduce(const std::string& key, const std::vector<std::string>& values) override {
        int sum = 0;
        for (const std::string& v : values) {
            sum += std::stoi(v);
        }
        return std::to_string(sum);
    }

    bool HasSpecialChar(const std::string& str) {
        return std::any_of(str.begin(), str.end(), [](unsigned char c) {
            return !std::isalnum(c) && !std::isspace(c);
        });
    }
};

#endif // WORD_COUNT_H