#include "include/geoHelper.hpp"
#include <cmath>
#include <cstdint>
#include <utility>

uint64_t GeoHelper::spread_int32_to_int64(uint32_t v) {
    uint64_t result = v;
    result = (result | (result << 16)) & 0x0000FFFF0000FFFFULL;
    result = (result | (result << 8)) & 0x00FF00FF00FF00FFULL;
    result = (result | (result << 4)) & 0x0F0F0F0F0F0F0F0FULL;
    result = (result | (result << 2)) & 0x3333333333333333ULL;
    result = (result | (result << 1)) & 0x5555555555555555ULL;
    return result;
}

uint64_t GeoHelper::interleave(uint32_t x, uint32_t y) {
    uint64_t x_spread = spread_int32_to_int64(x);
    uint64_t y_spread = spread_int32_to_int64(y);
    uint64_t y_shifted = y_spread << 1;
    return x_spread | y_shifted;
}

uint64_t GeoHelper::encode(double latitude, double longitude) {
    // Normalize to the range 0-2^26
    double normalized_latitude = std::pow(2, 26) * (latitude - MIN_LATITUDE) / LATITUDE_RANGE;
    double normalized_longitude = std::pow(2, 26) * (longitude - MIN_LONGITUDE) / LONGITUDE_RANGE;

    // Truncate to integers
    uint32_t lat_int = static_cast<uint32_t>(normalized_latitude);
    uint32_t lon_int = static_cast<uint32_t>(normalized_longitude);

    return interleave(lat_int, lon_int);
}

uint32_t GeoHelper::compact_int64_to_int32(uint64_t v) {
    v = v & 0x5555555555555555ULL;
    v = (v | (v >> 1)) & 0x3333333333333333ULL;
    v = (v | (v >> 2)) & 0x0F0F0F0F0F0F0F0FULL;
    v = (v | (v >> 4)) & 0x00FF00FF00FF00FFULL;
    v = (v | (v >> 8)) & 0x0000FFFF0000FFFFULL;
    v = (v | (v >> 16)) & 0x00000000FFFFFFFFULL;
    return static_cast<uint32_t>(v);
}

std::pair<double, double>
GeoHelper::convert_grid_numbers_to_coordinates(uint32_t grid_latitude_number,
                                               uint32_t grid_longitude_number) {
    // Calculate the grid boundaries
    double grid_latitude_min =
        MIN_LATITUDE + LATITUDE_RANGE * (grid_latitude_number / std::pow(2, 26));
    double grid_latitude_max =
        MIN_LATITUDE + LATITUDE_RANGE * ((grid_latitude_number + 1) / std::pow(2, 26));
    double grid_longitude_min =
        MIN_LONGITUDE + LONGITUDE_RANGE * (grid_longitude_number / std::pow(2, 26));
    double grid_longitude_max =
        MIN_LONGITUDE + LONGITUDE_RANGE * ((grid_longitude_number + 1) / std::pow(2, 26));

    // Calculate the center point of the grid cell

    double latitude = (grid_latitude_min + grid_latitude_max) / 2;
    double longitude = (grid_longitude_min + grid_longitude_max) / 2;

    return {longitude, latitude};
}

std::pair<double, double> GeoHelper::decode(uint64_t geo_code) {
    // Align bits of both latitude and longitude to take even-numbered position
    uint64_t y = geo_code >> 1;
    uint64_t x = geo_code;

    // Compact bits back to 32-bit ints
    uint32_t grid_latitude_number = compact_int64_to_int32(x);
    uint32_t grid_longitude_number = compact_int64_to_int32(y);

    return convert_grid_numbers_to_coordinates(grid_latitude_number, grid_longitude_number);
}

double GeoHelper::DegreeToRadian(double angle) {
    return M_PI * angle / 180.0;
}

double GeoHelper::HaversineDistance(const std::pair<double, double>& p1,
                                    const std::pair<double, double>& p2) {
    double lonRad1 = DegreeToRadian(p1.first);
    double lonRad2 = DegreeToRadian(p2.first);
    double latRad1 = DegreeToRadian(p1.second);
    double latRad2 = DegreeToRadian(p2.second);

    double diffLa = latRad2 - latRad1;
    double doffLo = lonRad2 - lonRad1;

    double computation =
        asin(sqrt(sin(diffLa / 2) * sin(diffLa / 2) +
                  cos(latRad1) * cos(latRad2) * sin(doffLo / 2) * sin(doffLo / 2)));
    return 2 * EarthRadiusKm * computation;
}