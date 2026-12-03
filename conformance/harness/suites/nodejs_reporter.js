'use strict';
const fs = require('fs');
const path = require('path');
const Mocha = require(require.resolve('mocha', { paths: [process.cwd()] }));

const { EVENT_RUN_END, EVENT_TEST_FAIL, EVENT_TEST_PASS, EVENT_TEST_PENDING } = Mocha.Runner.constants;

class ConformanceReporter extends Mocha.reporters.Spec {
  constructor(runner, options) {
    super(runner, options);
    const events = fs.openSync(process.env.SUPERHEAVY_MOCHA_EVENTS, 'w');
    const write = (event) => fs.writeSync(events, JSON.stringify(event) + '\n');
    const record = (outcome) => (runnable) => {
      const hook = runnable.type === 'hook';
      const owner = hook ? runnable.parent : runnable;
      write({
        outcome,
        hook,
        file: path.relative(process.cwd(), owner.file || runnable.file || ''),
        titlePath: owner.titlePath(),
      });
    };
    runner.on(EVENT_TEST_PASS, record('passed'));
    runner.on(EVENT_TEST_FAIL, record('failed'));
    runner.on(EVENT_TEST_PENDING, record('skipped'));
    runner.once(EVENT_RUN_END, () => {
      write({ end: true, failures: runner.stats.failures });
      fs.closeSync(events);
    });
  }
}

module.exports = ConformanceReporter;
