// SQLite-backed, request-staged subset of KV used by workers-oauth-provider 1.5.0.
// One authority serializes all requests; a successful operation commits all
// related writes (including refresh receipt) in one storage transaction.
const now = () => Math.floor(Date.now()/1000);
const asJson = v => JSON.stringify(v ?? null);
export function initOAuthState(storage) {
  storage.sql.exec("CREATE TABLE IF NOT EXISTS oauth_kv (k TEXT PRIMARY KEY, v TEXT NOT NULL, expires INTEGER, metadata TEXT)");
  storage.sql.exec("CREATE INDEX IF NOT EXISTS oauth_kv_expiration ON oauth_kv(expires)");
  storage.sql.exec("CREATE TABLE IF NOT EXISTS oauth_receipts (input TEXT PRIMARY KEY, grant_key TEXT NOT NULL, successor TEXT NOT NULL, expires INTEGER NOT NULL, iv TEXT NOT NULL, sealed TEXT NOT NULL)");
  storage.sql.exec("CREATE INDEX IF NOT EXISTS oauth_receipt_expiration ON oauth_receipts(expires)");
}
export class OAuthKV {
  constructor(storage) { this.storage=storage; this.changes=new Map(); }
  row(key) {
    const row=this.changes.has(key)?this.changes.get(key):
      this.storage.sql.exec("SELECT k,v,expires,metadata FROM oauth_kv WHERE k=?",key).toArray()[0];
    return row && (row.expires==null || row.expires>now()) ? row:null;
  }
  async get(key, options="text") {
    const row=this.row(key);
    if (!row) return null;
    const type=typeof options==="string"?options:(options?.type??"text");
    if (type==="text") return row.v;
    if (type==="json") return JSON.parse(row.v);
    throw new TypeError("Unsupported OAuth KV read type");
  }
  async put(key,value,options={}) {
    if (typeof value!=="string") throw new TypeError("Unsupported OAuth KV value");
    const expires=options.expiration??(options.expirationTtl!=null?now()+options.expirationTtl:null);
    if (expires!=null && (!Number.isSafeInteger(expires)||expires<=now())) throw new TypeError("Invalid expiration");
    this.changes.set(key,{k:key,v:value,expires,metadata:asJson(options.metadata)});
  }
  async delete(key) { this.changes.set(key,null); }
  async list({prefix="",limit=1000,cursor}={}) {
    const rows=new Map(this.storage.sql.exec(
      "SELECT k,expires,metadata FROM oauth_kv WHERE substr(k,1,length(?))=? AND (expires IS NULL OR expires>?)",prefix,prefix,now()
    ).toArray().map(row=>[row.k,row]));
    for(const [k,row] of this.changes) if(k.startsWith(prefix)) {
      if(row && (row.expires==null || row.expires>now())) rows.set(k,row); else rows.delete(k);
    }
    const after=cursor?decodeURIComponent(cursor):"";
    const keys=[...rows.keys()].filter(k=>!cursor||k>after).sort();
    const page=keys.slice(0,Math.max(1,Math.min(1000,limit)));
    return {keys:page.map(k=>({name:k,expiration:rows.get(k).expires??undefined,metadata:JSON.parse(rows.get(k).metadata??"null")})),
      list_complete:keys.length===page.length,cursor:keys.length===page.length?"":encodeURIComponent(page.at(-1))};
  }
  receipt(hash) {
    return this.storage.sql.exec("SELECT * FROM oauth_receipts WHERE input=? AND expires>?", hash, now()).toArray()[0]??null;
  }
  commit(receipt=null) {
    this.storage.transactionSync(()=>{
      const sql=this.storage.sql;
      sql.exec("DELETE FROM oauth_kv WHERE expires IS NOT NULL AND expires<=?",now());
      sql.exec("DELETE FROM oauth_receipts WHERE expires<=?",now());
      for(const [k,row] of this.changes) {
        if(row) sql.exec("INSERT OR REPLACE INTO oauth_kv(k,v,expires,metadata) VALUES(?,?,?,?)",k,row.v,row.expires,row.metadata);
        else sql.exec("DELETE FROM oauth_kv WHERE k=?",k);
      }
      if(receipt) sql.exec("INSERT OR REPLACE INTO oauth_receipts(input,grant_key,successor,expires,iv,sealed) VALUES(?,?,?,?,?,?)",
        receipt.input,receipt.grant_key,receipt.successor,receipt.expires,receipt.iv,receipt.sealed);
    });
  }
}
const encoder=new TextEncoder(), decoder=new TextDecoder();
const bytesToB64=bytes=>btoa(String.fromCharCode(...new Uint8Array(bytes)));
const b64ToBytes=text=>Uint8Array.from(atob(text),c=>c.charCodeAt(0));
export async function tokenHash(token) {
  return [...new Uint8Array(await crypto.subtle.digest("SHA-256",encoder.encode(token)))].map(n=>n.toString(16).padStart(2,"0")).join("");
}
async function receiptKey(token, hash) {
  const base=await crypto.subtle.importKey("raw",encoder.encode(token),"HKDF",false,["deriveKey"]);
  return crypto.subtle.deriveKey({name:"HKDF",hash:"SHA-256",salt:encoder.encode(hash),info:encoder.encode("tinstring/oauth-refresh-receipt/v1")},
    base,{name:"AES-GCM",length:256},false,["encrypt","decrypt"]);
}
const aad = r=>encoder.encode(JSON.stringify([r.input,r.grant_key,r.successor,r.expires]));
export async function sealReceipt(token, record, value) {
  const iv=crypto.getRandomValues(new Uint8Array(12)), key=await receiptKey(token,record.input);
  const sealed=await crypto.subtle.encrypt({name:"AES-GCM",iv,additionalData:aad(record)},key,encoder.encode(JSON.stringify(value)));
  return {...record,iv:bytesToB64(iv),sealed:bytesToB64(sealed)};
}
export async function openReceipt(token, record) {
  const key=await receiptKey(token,record.input);
  return JSON.parse(decoder.decode(await crypto.subtle.decrypt(
    {name:"AES-GCM",iv:b64ToBytes(record.iv),additionalData:aad(record)},key,b64ToBytes(record.sealed))));
}

// One-time import of registrations, never authorizations. ChatGPT reuses its
// registered client across reconnects; dropping it yields invalid_client.
// No legacy KV reads after the marker is committed. A fresh install records
// the same marker without importing anything.
const IMPORT_MARKER="migration:legacy-clients-v1";
const CLIENT_TTL=90*24*60*60;
export async function importLegacyClients(storage, legacy, enabled, acceptsRegistration) {
  const store=new OAuthKV(storage);
  if(await store.get(IMPORT_MARKER)) return;
  if(enabled) {
    if(!legacy) throw new Error("Missing legacy registration source");
    const page=await legacy.list({prefix:"client:",limit:257});
    if(!page.list_complete||page.keys.length>256) throw new Error("Legacy registration limit exceeded");
    const seen=new Set();
    let total=0;
    for(const entry of page.keys) {
      if(!/^client:[A-Za-z0-9_-]{1,160}$/.test(entry.name)||seen.has(entry.name)) throw new Error("Invalid legacy client key");
      seen.add(entry.name);
      const raw=await legacy.get(entry.name);
      if(raw===null) continue; // expired since the list operation
      if(typeof raw!=="string"||raw.length>16384||(total+=raw.length)>1024*1024) throw new Error("Legacy client record size exceeded");
      const c=JSON.parse(raw);
      if(!c||"client:"+c.clientId!==entry.name||!Number.isSafeInteger(c.registrationDate)||
        !acceptsRegistration({redirect_uris:c.redirectUris,grant_types:c.grantTypes,response_types:c.responseTypes})||
        !["none","client_secret_basic","client_secret_post"].includes(c.tokenEndpointAuthMethod))
        throw new Error("Unsupported legacy client registration");
      if(c.tokenEndpointAuthMethod!=="none"&&!/^[a-f0-9]{64}$/.test(c.clientSecret??""))
        throw new Error("Unsupported legacy client credential");
      const expires=entry.expiration!=null||c.registrationExpiresAt!=null
        ? Math.min(entry.expiration??Infinity,c.registrationExpiresAt??Infinity)
        : c.registrationDate+CLIENT_TTL;
      if(!Number.isSafeInteger(expires)) throw new Error("Invalid legacy client expiry");
      if(expires<=now()) continue;
      const migrated={clientId:c.clientId,redirectUris:c.redirectUris,clientName:typeof c.clientName==="string"?c.clientName.slice(0,256):undefined,
        grantTypes:c.grantTypes,responseTypes:c.responseTypes,registrationDate:c.registrationDate,registrationExpiresAt:expires,
        tokenEndpointAuthMethod:c.tokenEndpointAuthMethod,authMethodExplicit:c.authMethodExplicit===true,
        ...(c.tokenEndpointAuthMethod==="none"?{}:{clientSecret:c.clientSecret})};
      await store.put(entry.name,JSON.stringify(migrated),{expiration:expires});
    }
  }
  await store.put(IMPORT_MARKER,"complete");
  store.commit();
}
