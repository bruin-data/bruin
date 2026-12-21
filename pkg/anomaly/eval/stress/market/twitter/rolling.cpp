// Fast path for last-point, upper-tail hybrid ESD. Use R's own STL and
// Student quantiles. Check against Twitter's R detector in replay.R.
#include <algorithm>
#include <cmath>
#include <vector>
#include <Rinternals.h>

using STL = void (*)(double*, int*, int*, int*, int*, int*, int*, int*, int*,
                    int*, int*, int*, int*, int*, double*, double*, double*, double*);

static double median(std::vector<double> &v) {
    std::sort(v.begin(), v.end());
    return (v[v.size()/2] + v[(v.size()-1)/2]) / 2;
}

extern "C" SEXP rolling(SEXP symbol, SEXP data, SEXP period, SEXP critical) {
    auto stl = reinterpret_cast<STL>(R_ExternalPtrAddrFn(symbol));
    int p = Rf_asInteger(period), n = 4*p, size = Rf_length(data);
    int sw = 10*n+1, tw = int(std::ceil(1.5*p/(1-1.5/sw))) | 1, lw = p | 1;
    int sj = (sw+9)/10, tj = (tw+9)/10, lj = (lw+9)/10;
    int zero = 0, one = 1, outer = 15, limit = n/10;
    std::vector<double> weight(n), season(n), trend(n), work((n+2*p)*5), residual(n), scratch(n);
    SEXP out = PROTECT(Rf_allocVector(REALSXP, size));
    std::fill_n(REAL(out), size, NA_REAL);
    for (int t=n-1; t<size; ++t) {
        double *window = REAL(data)+t-n+1;
        stl(window, &n, &p, &sw, &tw, &lw, &zero, &one, &one, &sj, &tj, &lj,
            &one, &outer, weight.data(), season.data(), trend.data(), work.data());
        scratch.assign(window, window+n);
        double level = median(scratch);
        residual.resize(n);
        for (int i=0; i<p; ++i) {
            long double total = 0;
            for (int j=i; j<n; j+=p) total += season[j];
            for (int j=i; j<n; j+=p) residual[j] = window[j] - double(total/4) - level;
        }
        // ESD flags every rank through the last significant removal, not
        // just the ranks with significant deviations in their own round.
        bool removed = false;
        double score = 0;
        for (int k=0; k<limit; ++k) {
            auto high = std::max_element(residual.begin(), residual.end());
            if (high+1 == residual.end()) removed = true;
            scratch = residual;
            double center = median(scratch);
            for (auto &v: scratch) v = std::abs(v-center);
            double mad = 1.4826 * median(scratch);
            if (mad == 0) break;
            if (removed) {
                double stat = (*high-center)/mad;
                for (int j=0; j<Rf_ncols(critical); ++j)
                    if (stat > REAL(critical)[k+j*limit]) score = std::max(score, double(j+1));
            }
            residual.erase(high);
        }
        REAL(out)[t] = score;
    }
    UNPROTECT(1);
    return out;
}
