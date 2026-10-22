-- Created after the tables are filled, so a large one-time copy does not
-- maintain these indexes row by row. Excluding cold rows keeps hot lookups
-- independent of conversation history.
CREATE INDEX hb_scan_hot ON hb_scan_row(ref,hot,owner) WHERE hot>0;
CREATE INDEX hb_scan_message ON hb_scan_row(ref,table_name,message,hot) WHERE hot>0;
CREATE INDEX hb_scan_recent_user ON hb_scan_row(ref,hot_until) WHERE table_name='message' AND hot=2;
CREATE INDEX hb_scan_owner_ref ON hb_scan_owner(ref,session);
