using Netsim.Net;

namespace Netsim.Scenario;

/// <summary>Latency models used by the Ethereum networking studies this simulator is compared with.</summary>
public static class Presets
{
    /// <summary>
    /// The 12-city model of ethereum/dc-networking's PQ Gasper Shadow study
    /// (research/pq-gasper/gossipsub/sim/perturb.py: WonderNetwork averages, us-east = New York, us-west = San Francisco).
    /// </summary>
    public static (Geo Geo, double[] Weights) Ethereum12()
    {
        string[] names = { "us-east", "us-west", "lon", "fra", "ams", "par", "hel", "tyo", "sin", "sel", "syd", "gru" };
        // 0 North America, 1 Europe, 2 Asia, 3 Oceania, 4 South America
        int[] continent = { 0, 0, 1, 1, 1, 1, 1, 2, 2, 2, 3, 4 };
        double[] weights = { 27.7, 7.5, 6.5, 19.5, 5.5, 7.0, 6.3, 5.5, 5.0, 2.0, 1.9, 2.0 };
        double[,] rtt =
        {
            { 2, 63, 70, 91, 76, 82, 116, 166, 228, 204, 197, 110 },
            { 63, 2, 140, 156, 148, 148, 180, 104, 173, 135, 149, 173 },
            { 70, 140, 2, 18, 8, 8, 33, 242, 155, 232, 255, 193 },
            { 91, 156, 18, 2, 11, 17, 26, 233, 157, 235, 248, 205 },
            { 76, 148, 8, 11, 2, 14, 30, 235, 155, 235, 250, 195 },
            { 82, 148, 8, 17, 14, 2, 40, 240, 150, 242, 255, 190 },
            { 116, 180, 33, 26, 30, 40, 2, 260, 177, 250, 275, 225 },
            { 166, 104, 242, 233, 235, 240, 260, 2, 66, 31, 99, 255 },
            { 228, 173, 155, 157, 155, 150, 177, 66, 2, 83, 92, 324 },
            { 204, 135, 232, 235, 235, 242, 250, 31, 83, 2, 166, 290 },
            { 197, 149, 255, 248, 250, 255, 275, 99, 92, 166, 2, 313 },
            { 110, 173, 193, 205, 195, 190, 225, 255, 324, 290, 313, 2 },
        };
        return (new Geo(names, continent, rtt, intraCityRttMs: 2), weights);
    }

    /// <summary>
    /// The 5-region model of the SEACAST / EIP-8411 studies (eth-networking-lab geo.go): one-way latencies in ms,
    /// region weights 35/20/10/25/10. Per-pair scaling (0.8–1.2) is applied by the world builder.
    /// </summary>
    public static (Geo Geo, double[] Weights) Seacast5()
    {
        string[] names = { "eu", "na-east", "na-west", "asia", "rest" };
        int[] continent = { 1, 0, 0, 2, 3 };
        double[] weights = { 35, 20, 10, 25, 10 };
        double[,] oneWay =
        {
            { 8, 40, 70, 90, 110 },
            { 40, 8, 30, 80, 60 },
            { 70, 30, 8, 60, 70 },
            { 90, 80, 60, 10, 70 },
            { 110, 60, 70, 70, 15 },
        };
        var rtt = new double[5, 5];
        for (int i = 0; i < 5; i++)
        {
            for (int j = 0; j < 5; j++)
                rtt[i, j] = 2 * oneWay[i, j];
        }

        return (new Geo(names, continent, rtt, intraCityRttMs: 16), weights);
    }
}
