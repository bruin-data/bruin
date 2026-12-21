# Run from the repository root. The vector API requires a period; its
# shipped defaults are 10% maximum removals, positive only, alpha .05.
root <- Sys.getenv('MARKET')
source(file.path(Sys.getenv('TWITTER'), 'R', 'detect_anoms.R'))
dyn.load(file.path(root, 'rolling.so'))
stl_symbol <- getNativeSymbolInfo('stl', PACKAGE=getLoadedDLLs()[['stats']])$address
index <- read.csv(file.path(root, 'twitter.csv'))
inputs <- file(file.path(root, 'values.bin'), 'rb')
output <- file(file.path(root, 'twitter.bin'), 'wb')
alpha <- c(.10, .05, .025, .01, .005, .001, .0001, 1e-5, 1e-6, 1e-8, 1e-10, 1e-12)
elapsed <- 0
checks <- 0
for (i in seq_len(nrow(index))) {
    row <- index[i, ]
    y <- readBin(inputs, 'double', n=row$N)
    p <- row$period
    n <- p*4L
    start <- proc.time()[3]
    left <- n+1-seq_len(trunc(n*.1))
    critical <- sapply(alpha, function(a) {
        t <- qt(1-a/left, left-2)
        t*(left-1)/sqrt((left-2+t^2)*left)
    })
    dim(critical) <- c(length(left), length(alpha))
    z <- .Call('rolling', stl_symbol, y, p, critical)
    if (row$Group != 'nab') elapsed <- elapsed + proc.time()[3] - start
    writeBin(z, output)
    # Compare real windows spanning both positive and negative decisions.
    for (j in unique(c(length(y), head(which(z >= 2), 1)))) {
        window <- data.frame(timestamp=seq_len(n), count=y[(j-n+1):j])
        original <- detect_anoms(window, k=.1, num_obs_per_period=p)
        if ((n %in% original$anoms) != (z[j] >= 2)) stop(sprintf('Mismatch %d/%d', i, j))
        checks <- checks+1
    }
    if (i %% 25 == 0 || row$N > 10000) cat(i, elapsed, checks, '\n')
}
close(inputs)
close(output)
cat('Checked', checks, 'windows against Twitter detect_anoms\n')
writeLines(sprintf('{"Default":2,"Grid":[%s],"Alpha":[%s],"Seconds":%f}',
                   paste(seq_along(alpha), collapse=','), paste(alpha, collapse=','), elapsed),
           file.path(root, 'twitter.config'))
