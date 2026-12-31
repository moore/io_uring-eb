// Offline enumeration of UKVLSM1 page choices. Only the filters come from LevelDB.
#include <leveldb/filter_policy.h>
#include <leveldb/slice.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <memory>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

using Key = std::string;
using Policy = std::unique_ptr<const leveldb::FilterPolicy>;
constexpr unsigned records = 65536, tables = 8, per_table = records / tables;

Key key(uint64_t id) {
    Key k(8, '\0');
    for (unsigned i = 0; i < 8; ++i) k[7 - i] = static_cast<char>(id >> (8 * i));
    return k;
}

struct Page {
    unsigned start, end;
    std::string filter;
};

struct Run {
    std::vector<Key> keys;
    std::vector<Page> pages;
    std::string filter;

    size_t build(const Policy& policy, bool by_page) {
        if (keys.size() != per_table || !std::is_sorted(keys.begin(), keys.end()))
            throw std::logic_error("invalid fixture");
        std::vector<leveldb::Slice> slices(keys.begin(), keys.end());
        if (policy && !by_page) policy->CreateFilter(slices.data(), per_table, &filter);
        size_t bytes = filter.size();
        for (unsigned i = 0; i < per_table; ) {
            // The first page also holds a 32-byte table header.
            unsigned end = std::min(per_table, i + (i == 0 ? 254u : 256u));
            pages.push_back({i, end, {}});
            if (policy && by_page) {
                policy->CreateFilter(slices.data() + i, end - i, &pages.back().filter);
                bytes += pages.back().filter.size();
            }
            i = end;
        }
        return bytes;
    }
};

struct Counts {
    uint64_t queries = 0, candidates = 0, probes = 0;
    double average() const { return double(probes) / queries; }
};

// Keys are ranked first, then assigned to runs. Changing their bytes leaves
// range overlap and all 4 KiB index-page boundaries unchanged.
std::vector<Key> dataset(const std::string& shape) {
    std::vector<Key> keys;
    std::mt19937_64 rng(7123);
    for (unsigned i = 0; i < records; ++i) {
        if (shape == "random") keys.push_back(key(rng()));
        else if (shape == "prefix") keys.push_back("tenant-1" + key(i));
        else keys.push_back(key(i));
    }
    std::sort(keys.begin(), keys.end());
    if (std::adjacent_find(keys.begin(), keys.end()) != keys.end())
        throw std::logic_error("unexpected duplicate");
    return keys;
}

void measure(const std::vector<Key>& ordered, const std::string& shape,
             const std::string& layout, unsigned bits, const std::string& scope) {
    std::array<Run, tables> runs;
    unsigned older = 0;
    for (unsigned k = 0; k < records; ++k) {
        unsigned table = k % tables;
        if (layout == "ranges") table = k / per_table;
        if (layout == "delta" && table != 0) table = 1 + older++ / per_table;
        runs.at(table).keys.push_back(ordered[k]);
    }
    Policy policy(bits ? leveldb::NewBloomFilterPolicy(bits) : nullptr);
    const bool by_page = scope == "page";
    size_t bytes = 0;
    for (unsigned i = 0; i < tables; ++i) {
        if (scope == "newest" && i != 0) runs[i].build(nullptr, false);
        else bytes += runs[i].build(policy, by_page);
    }

    auto lookup = [&](const Key& k, Counts& c) {
        ++c.queries;
        for (const auto& run : runs) {
            const auto& keys = run.keys;
            if (k < keys.front() || k > keys.back()) continue;
            ++c.candidates;
            if (!run.filter.empty() && !policy->KeyMayMatch(k, run.filter)) continue;
            auto p = std::lower_bound(run.pages.begin(), run.pages.end(), k,
                [&](const Page& page, const Key& q) { return keys[page.end - 1] < q; });
            if (p == run.pages.end()) throw std::logic_error("missing page");
            if (policy && by_page && !policy->KeyMayMatch(k, p->filter)) continue;
            ++c.probes;
            if (std::binary_search(keys.begin() + p->start, keys.begin() + p->end, k))
                return true;
        }
        return false;
    };

    Counts hit, gap, beyond;
    for (unsigned i = 0; i < records; ++i) {
        const auto& k = ordered[i];
        if (!lookup(k, hit)) throw std::logic_error("lost a key");
        // Appending a zero byte falls between adjacent equal-length keys.
        if (i + 1 < records && lookup(k + '\0', gap)) throw std::logic_error("false hit");
    }
    Key absent = shape == "numeric" ? key(records) : ordered.back() + '\0';
    if (lookup(absent, beyond) || beyond.candidates != 0 || beyond.probes != 0)
        throw std::logic_error("range check failed");
    std::cout << shape << ',' << layout << ',' << scope << ',' << bits << ',' << bytes << ','
              << hit.candidates << ',' << hit.probes << ',' << gap.candidates << ','
              << gap.probes << ',' << hit.average() << ',' << gap.average() << ','
              << 0.95 * hit.average() + 0.05 * beyond.average() << '\n';
}

int main() {
    std::cout << "keys,layout,filter,bits_per_key,filter_bytes,hit_candidates,hit_pages,"
                 "gap_candidates,gap_pages,pages_per_hit,pages_per_gap,fixture_pages_per_get\n"
              << std::fixed << std::setprecision(6);
    for (const auto* shape : {"numeric", "random", "prefix"}) {
        auto ordered = dataset(shape);
        for (const auto* layout : {"modulo", "delta", "ranges"}) {
            measure(ordered, shape, layout, 0, "none");
            for (unsigned bits : {6, 10, 14}) {
                measure(ordered, shape, layout, bits, "table");
                measure(ordered, shape, layout, bits, "page");
                if (std::string(layout) == "delta") measure(ordered, shape, layout, bits, "newest");
            }
        }
    }
}
