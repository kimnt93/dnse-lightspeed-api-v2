# This entry's commands: make install (once), make check, make check-static, make build.
#
# The repository is one entry of the vth community catalog, `connector/kimnt93/dnse-lightspeed-api-v2`, with the
# layout of EquitySI/vth-community's `_template/connector` at its root. Inside a checkout of
# vth-community (ROOT holds mk/entry.mk) the catalog's own commands run. On its own, `make
# install` fetches the checker named in checker.txt (vth-community at one commit, and the core
# at that commit's CORE_REVISION) into .vth-tools/, and `make check` copies the files git tracks
# to .vth-tools/vth-community/connector/kimnt93/dnse-lightspeed-api-v2/ and runs the same check there:
# the core checker (--type connector) and pytest on tests/.
ROOT ?= ../../..
TYPE := connector
OWNER := kimnt93
NAME := dnse-lightspeed-api-v2

ifneq ($(wildcard $(ROOT)/mk/entry.mk),)
include $(ROOT)/mk/entry.mk
else

.PHONY: install check check-static build stage clean

PYTHON ?= python3
TOOLS ?= .vth-tools
COMMUNITY := $(TOOLS)/vth-community
ENTRY := $(TYPE)/$(OWNER)/$(NAME)
CHECKER_REPOSITORY := $(shell sed -n 's/^repository  *//p' checker.txt)
CHECKER_REVISION := $(shell sed -n 's/^revision  *//p' checker.txt)

# The checker at the commit checker.txt names (public repositories, no credential), then the core
# at its CORE_REVISION and pytest.
install:
	rm -rf $(COMMUNITY)
	git init -q $(COMMUNITY)
	GIT_TERMINAL_PROMPT=0 git -C $(COMMUNITY) fetch -q --depth 1 $(CHECKER_REPOSITORY) $(CHECKER_REVISION)
	git -C $(COMMUNITY) checkout -q FETCH_HEAD
	$(MAKE) -C $(COMMUNITY) install-core PYTHON=$(PYTHON)

# This repository's files as git publishes them, in the entry folder of the checker's checkout.
stage:
	@test -f $(COMMUNITY)/scripts/check_entry.py || { echo "run make install first"; exit 2; }
	rm -rf $(COMMUNITY)/$(ENTRY)
	mkdir -p $(COMMUNITY)/$(ENTRY)
	git ls-files -z --cached --others --exclude-standard | tar --null -T - -cf - | tar -xf - -C $(COMMUNITY)/$(ENTRY)

check: stage
	cd $(COMMUNITY) && $(PYTHON) scripts/check_entry.py --type $(TYPE) --entry $(ENTRY) --repository "$(CURDIR)"

check-static: stage
	cd $(COMMUNITY) && $(PYTHON) scripts/check_entry.py --type $(TYPE) --entry $(ENTRY) --repository "$(CURDIR)" --static

build: stage
	cd $(COMMUNITY) && $(PYTHON) scripts/build_entry.py --type $(TYPE) --entry $(ENTRY)

clean:
	rm -rf $(TOOLS)

endif
