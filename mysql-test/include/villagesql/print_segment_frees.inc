# Print the storage segment frees logged since the previous call. The caller
# writes the number of frees already in the error log to
# $MYSQLTEST_VARDIR/tmp/segment_frees_seen.txt before the first call. Frees are
# logged only with innodb_print_ddl_logs=ON.

--perl
use strict;
my $dir = $ENV{MYSQLTEST_VARDIR};
my @frees;
open(my $fh, "<", "$dir/log/mysqld.1.err") or die $!;
while (<$fh>) { push @frees, $1 if /InnoDB: Freed (\d+) storage segments/; }
close($fh);
open(my $sf, "<", "$dir/tmp/segment_frees_seen.txt") or die $!;
my $seen = <$sf>;
close($sf);
chomp($seen);
print "Segment frees: ", @frees - $seen, "\n";
print "  freed $_ segments\n" for @frees[$seen .. $#frees];
open($sf, ">", "$dir/tmp/segment_frees_seen.txt") or die $!;
print $sf scalar(@frees), "\n";
close($sf);
EOF
