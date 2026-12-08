#include <cstdint>
#include <utility>

class GeoHelper {
  private:
    static uint64_t spread_int32_to_int64(uint32_t v);
    static uint64_t interleave(uint32_t x, uint32_t y);

    static std::pair<double, double>
    convert_grid_numbers_to_coordinates(uint32_t grid_latitude_number,
                                        uint32_t grid_longitude_number);
    static uint32_t compact_int64_to_int32(uint64_t v);
    static double DegreeToRadian(double angle);

  public:
    constexpr static double MIN_LATITUDE = -85.05112878;
    constexpr static double MAX_LATITUDE = 85.05112878;
    constexpr static double MIN_LONGITUDE = -180.0;
    constexpr static double MAX_LONGITUDE = 180.0;

    constexpr static double LATITUDE_RANGE = MAX_LATITUDE - MIN_LATITUDE;
    constexpr static double LONGITUDE_RANGE = MAX_LONGITUDE - MIN_LONGITUDE;

    constexpr static double EarthRadiusKm = 6372797.560856;

    static uint64_t encode(double latitude, double longitude);
    static std::pair<double, double> decode(uint64_t score);

    static double HaversineDistance(const std::pair<double, double>& p1,
                                    const std::pair<double, double>& p2);
};