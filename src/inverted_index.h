#ifndef INVERTED_INDEX_H
#define INVERTED_INDEX_H

#include <iostream>
#include <string>
#include <sstream>
#include <vector>
#include <set>
#include <algorithm>
#include "worker.h"

class InvertedIndexPlugin : public MapReducePlugin {
public:
    std::vector<std::pair<std::string, std::string>> Map(const std::string& key, const std::string& value) override {
        std::vector<std::pair<std::string, std::string>> res;
        std::string word;
        std::stringstream ss(value);
        
        while (ss >> word) {
            if (!HasSpecialChar(word)) {
                res.push_back({word, key});
            }
        }
        return res;
    }

    std::string Reduce(const std::string& key, const std::vector<std::string>& values) override {
        std::set<std::string> unique_docs(values.begin(), values.end());
        
        std::string result;
        for (auto it = unique_docs.begin(); it != unique_docs.end(); ++it) {
            result += *it;
            if (std::next(it) != unique_docs.end()) {
                result += ", ";
            }
        }
        return result;
    }

    bool HasSpecialChar(const std::string& str) {
        return std::any_of(str.begin(), str.end(), [](unsigned char c) {
            return !std::isalnum(c) && !std::isspace(c);
        });
    }
};

#endif // INVERTED_INDEX_H