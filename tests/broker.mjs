import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { connect } from 'node:net';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { mkdtempSync, rmSync } from 'node:fs';

test('subscriptions release idle members and resume after restart', {timeout: 15000}, async t => {
  const data = mkdtempSync('target/safka-test-');
  const port = 20000 + Math.floor(Math.random()*20000);
  const base = 'http://127.0.0.1:' + (port+1);
  let child;
  async function stop() {
    if (child?.kill()) await once(child, 'exit');
  }
  t.after(async () => {
    await stop();
    rmSync(data, {recursive:true, force:true});
  });
  async function start() {
    child = spawn(process.platform === 'win32' ? 'target/debug/safka.exe' : 'target/debug/safka', [], {
      stdio:'inherit',
      env: {...process.env, SAFKA_HOST:'127.0.0.1', SAFKA_DATA_DIR:data, SAFKA_PORT:port,
            SAFKA_HTTP_PORT:port+1, SAFKA_PARTITIONS:2, SAFKA_RETENTION:10}
    });
    for (let i=0; i<60; i++) {
      await delay(50);
      assert.equal(child.exitCode, null);
      const response = await fetch(base+'/health').catch(()=>null);
      if (response?.ok && (await response.json()).status==='ok') return;
    }
    assert.fail('startup timed out');
  }
  function client() {
    const socket = connect(port,'127.0.0.1');
    const lines = createInterface({input:socket})[Symbol.asyncIterator]();
    t.after(()=>socket.destroy());
    return {
      close:()=>socket.end(),
      send:cmd=>socket.write(JSON.stringify(cmd)+'\n'),
      read:async()=>JSON.parse((await lines.next()).value)
    };
  }
  const subscribe = {type:'subscribe',topic:'jobs',consumer:'one',group:'workers'};
  const produce = {type:'produce',topic:'jobs',partition:0,value:'queued'};
  await start();
  const idle = client();
  idle.send(subscribe);
  assert.deepEqual((await idle.read()).partitions,[0,1]);
  const duplicate = client();
  duplicate.send(subscribe);
  assert.equal((await duplicate.read()).type,'error');
  idle.close();
  await delay(250);
  const reader = client();
  reader.send(subscribe);
  assert.equal((await reader.read()).type,'subscribed');
  const writer = client();
  writer.send({type:'ping'});
  writer.send(produce);
  assert.equal((await writer.read()).type,'pong');
  assert.equal((await writer.read()).offset,0);
  assert.equal((await reader.read()).record.value,'queued');
  await delay(250);
  reader.close();
  writer.close();
  await stop();
  await start();
  const topics = await (await fetch(base+'/api/v1/topics')).json();
  assert.equal(topics[0].partitions[0].next_offset,1);
  const next = client();
  next.send(produce);
  assert.equal((await next.read()).offset,1);
  next.send(subscribe);
  assert.equal((await next.read()).type,'subscribed');
  assert.equal((await next.read()).record.offset,1);
  next.close();
});
