#pragma once

#include <sqlite3.h>
#include <string>
#include <vector>

namespace gateway {

struct OfflineRecord {
    int64_t     id;
    std::string timestamp;
    std::string payload;
};

class SqliteManager {
public:
    // Opens (or creates) the database file and ensures the table exists.
    explicit SqliteManager(const std::string& db_path = "offline_data.db");
    ~SqliteManager();

    SqliteManager(const SqliteManager&)            = delete;
    SqliteManager& operator=(const SqliteManager&) = delete;

    // Insert a payload row with the current UTC timestamp.
    // Returns true on success.
    bool InsertData(const std::string& payload);

    // Fetch the oldest `limit` rows, delete them, and return the records.
    std::vector<OfflineRecord> GetAndRemoveOldestData(int limit);

private:
    void Exec(const char* sql);   // throws on error

    sqlite3* db_ = nullptr;
};

} // namespace gateway
