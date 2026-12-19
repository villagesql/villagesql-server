/* Copyright (c) 2026 VillageSQL Contributors
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public License
 * as published by the Free Software Foundation; either version 2
 * of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program; if not, see <https://www.gnu.org/licenses/>.
 */

// Test try/catch protection within veb_file.cc
//
// Uses VEF_GENERATE_REGISTRATION to insert throw within register
// and unregister related functions

#include <villagesql/vsql.h>
#include <stdexcept>

static void on_init_hook() {}

static void on_deinit_hook() { throw std::runtime_error("on_deinit throw"); }

VEF_GENERATE_REGISTRATION(
    make_extension().on_init<&on_init_hook>().on_deinit<&on_deinit_hook>())

extern "C" vef_registration_t *vef_register(vef_register_arg_t *arg) {
  auto *reg = _vef_do_register(arg);
  return reg;
}

extern "C" void vef_unregister(vef_unregister_arg_t *arg,
                               vef_registration_t *reg) {
  (void)arg;
  (void)reg;
}
