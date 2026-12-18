"""External compile probes. Consume only a path dependency, never the SINS dev graph."""
import json, os, subprocess, tempfile
from pathlib import Path

root = Path(__file__).resolve().parents[1]
cases = {
    "embedded": (
        "use sins::{Kernel, Admin, Client, Observer};",
        [("use sins::engine::host;", "host"), ("use sins::engine::assembly;", "assembly"),
         ("use sins::Hub;", "Hub"),
         ("use sins::hub::FixtureBackend;", "FixtureBackend"),
         ("fn f(k:&Kernel){let _=k.admin();}", "admin"),
         ("fn f(c:&Client){let _=c.admin();}", "admin"),
         ("fn f(c:&Client){let _=c.set_principals(vec![]);}", "set_principals"),
         ("fn f(o:&Observer){let _=o.append(todo!());}", "append"),
         ("fn f(o:&Observer){let _=o.admin();}", "admin"),
         ("fn f(a:&Admin){let _=a.put_registry(todo!(),None);}", "put_registry"),
         ("fn f(a:&Admin){let _=a.registry(todo!());}", "registry"),
         ("fn f(a:&Admin){let _=&a.live;}", "live"),
        ],
    ),
    "host": (
        "use sins::engine::host;",
        [
            ("use sins::engine::assembly;", "assembly"),
            ("use host::ServerHub;", "ServerHub"),
            ("use host::Launched;", "Launched"),
            ("use host::Core;", "Core"),
            ("fn f(c:&host::ops::Context){let _=&c.hub;}", "hub"),
            ("fn f(c:&host::ops::Context){let _=&c.auth;}", "auth"),
            ("fn f(c:&host::ops::Context){let _=&c.services;}", "services"),
            ("fn f(r:&host::Runtime){let _=&r.supervisor;}", "supervisor"),
            ("fn f(r:&host::Runtime){let _=&r.core;}", "core"),
            ("fn f(r:&host::Runtime){let _=r.release();}", "release"),
            ("fn f(r:&host::Reader){let _=&r.hub;}", "hub"),
            ("fn f(r:&host::Reader){let _=r.append(());}", "append"),
            ("fn f(h:&host::Hosted<(),()>){let _=&h.store;}", "store"),
            ("use sins::engine::ops;", "ops"),
        ],
    ),
    "federation": (
        "use sins::federation::{Challenge, Prompt, TreatyRef}; fn check(){let _=TreatyRef::sign;}",
        [
            ("fn f(){let _=Challenge::sign;}", "sign"),
            ("fn f(){let _=Prompt::sign;}", "sign"),
        ],
    ),
    "assembly": (
        "use sins::engine::assembly;",
        [
            ("use assembly::ServerHub;", "ServerHub"),
            ("use assembly::Components;", "Components"),
            ("fn f(h:&sins::Admin){let _=h.set_external_triager(todo!(),true);}", "set_external_triager"),
            ("fn f(h:&sins::engine::host::Hosted<(),()>){let _=assembly::components(h);}", "components"),
        ],
    ),
}
with tempfile.TemporaryDirectory() as temp:
    d=Path(temp)
    (d/'src').mkdir()
    env=dict(os.environ)
    env.setdefault("CARGO_TARGET_DIR",str(d/'target'))
    def check(text):
        (d/'src/lib.rs').write_text('#![allow(unused_imports)]\n'+text+'\n')
        r=subprocess.run(['cargo','check','--offline','--message-format=json'],cwd=d,env=env,capture_output=True,text=True)
        return r.returncode, [msg["message"] for line in r.stdout.splitlines()
                if (msg:=json.loads(line)).get("reason")=="compiler-message" and msg["message"]["level"]=="error"],r.stderr
    for feature,(positive,negative) in cases.items():
        (d/'Cargo.toml').write_text('[package]\nname="boundary-consumer"\nedition="2024"\nversion="0.0.0"\n[workspace]\n[dependencies]\nsins={path='+json.dumps(str(root))+',features=["'+feature+'"]}\n[profile.dev]\ndebug=false\nsplit-debuginfo="off"\n')
        code, errors, stderr=check(positive)
        if code: raise RuntimeError((feature, errors,stderr))
        for test,word in negative:
            code, errors, stderr=check(positive+'\n'+test)
            if not code or not any(word in e['message'] and (e.get('code') or {}).get('code') in {'E0432','E0603','E0609','E0599','E0616','E0425','E0624'} for e in errors):
                raise RuntimeError((feature,test,errors,stderr))
        print(feature, 'positive build passed, rejected',len(negative),'forbidden accesses',flush=True)
