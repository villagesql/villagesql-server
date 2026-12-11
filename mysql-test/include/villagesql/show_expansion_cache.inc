# Print which entries of update_test's expansion cache directory are present.
# Requires the environment variables MYSQLD_DATADIR, V1_SHA (the installed
# build) and V2_SHA (the pending target build).

--perl
use strict;
my $ext_dir = "$ENV{MYSQLD_DATADIR}/.veb_expansion_cache/update_test";
my %entries = (
  'v1 build'    => $ENV{V1_SHA},
  'v2 build'    => $ENV{V2_SHA},
  'old build'   => '0123456789abcdef' x 4,
  'not a build' => 'not_a_build',
);
for my $label (sort keys %entries) {
  my $present = -d "$ext_dir/$entries{$label}" ? 'present' : 'absent';
  print "$label: $present\n";
}
EOF
