# Prints the number of FREE records replayed since the previous call, counted
# from the error log. The first count is written by knn_ddl_log.test to
# $MYSQLTEST_VARDIR/tmp/knn_free_replay_base.txt.

--perl
use strict;
my $dir = $ENV{MYSQLTEST_VARDIR};
my $n = 0;
open(my $fh, "<", "$dir/log/mysqld.1.err") or die $!;
while (<$fh>) { $n++ if /DDL log replay : \[DDL record: FREE,/; }
close($fh);
open(my $bf, "<", "$dir/tmp/knn_free_replay_base.txt") or die $!;
my $base = <$bf>;
close($bf);
chomp($base);
open($bf, ">", "$dir/tmp/knn_free_replay_base.txt") or die $!;
print $bf "$n\n";
close($bf);
print "FREE replays: ", $n - $base, "\n";
EOF
