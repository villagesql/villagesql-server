# List the entries of update_test's expansion cache directory, sorted. The
# builds named by the environment variables V1_SHA and V2_SHA print as
# "v1 build" and "v2 build", and any other entry prints by name. Requires
# MYSQLD_DATADIR in the environment too.

--perl
use strict;
my $ext_dir = "$ENV{MYSQLD_DATADIR}/.veb_expansion_cache/update_test";
my %labels = ($ENV{V1_SHA} => 'v1 build', $ENV{V2_SHA} => 'v2 build');
opendir(my $dh, $ext_dir) or die "Can't open $ext_dir: $!";
my @entries = grep { $_ ne '.' && $_ ne '..' } readdir($dh);
closedir($dh);
print "Expansion cache entries:\n";
print "  $_\n" for sort map { $labels{$_} // $_ } @entries;
EOF
