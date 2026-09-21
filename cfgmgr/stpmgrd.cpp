#include <fstream>

#include "stpmgr.h"
#include "netdispatcher.h"
#include "netlink.h"
#include "select.h"
#include "warm_restart.h"

using namespace std;
using namespace swss;

bool gSwssRecord = false;
bool gLogRotate = false;
ofstream gRecordOfs;
string gRecordFile;

#define SELECT_TIMEOUT 1000

int main(int argc, char **argv)
{
    Logger::linkToDbNative("stpmgrd");
    SWSS_LOG_ENTER();

    SWSS_LOG_NOTICE("--- Starting stpmgrd ---");

    FILE *dbg_file = fopen("/stpmgrd_dbg_reload", "r");
    if (dbg_file)
    {
        Logger::setMinPrio(Logger::SWSS_DEBUG);
        fclose(dbg_file);
    }

    try
    {
        DBConnector conf_db(CONFIG_DB, DBConnector::DEFAULT_UNIXSOCKET, 0);
        DBConnector app_db(APPL_DB, DBConnector::DEFAULT_UNIXSOCKET, 0);
        DBConnector state_db(STATE_DB, DBConnector::DEFAULT_UNIXSOCKET, 0);

        WarmStart::initialize("stpmgrd", "stpd");
        WarmStart::checkWarmStart("stpmgrd", "stpd");

        // Config DB Tables
        TableConnector conf_stp_global_table(&conf_db, CFG_STP_GLOBAL_TABLE_NAME);
        TableConnector conf_stp_vlan_table(&conf_db, CFG_STP_VLAN_TABLE_NAME);
        TableConnector conf_stp_vlan_port_table(&conf_db, CFG_STP_VLAN_PORT_TABLE_NAME);
        TableConnector conf_stp_port_table(&conf_db, CFG_STP_PORT_TABLE_NAME);
        TableConnector conf_mst_global_table(&conf_db, "STP_MST");
        TableConnector conf_mst_inst_table(&conf_db, "STP_MST_INST");
        TableConnector conf_mst_inst_port_table(&conf_db, "STP_MST_PORT");
        // VLAN DB Tables
        TableConnector state_vlan_member_table(&state_db, STATE_VLAN_MEMBER_TABLE_NAME);

        // LAG Tables
        TableConnector conf_lag_member_table(&conf_db, CFG_LAG_MEMBER_TABLE_NAME);
        vector<TableConnector> tables = {
            conf_stp_global_table,
            conf_stp_vlan_table,
            conf_stp_vlan_port_table,
            conf_stp_port_table,
            conf_lag_member_table,
            state_vlan_member_table,
            conf_mst_global_table,
            conf_mst_inst_table,
            conf_mst_inst_port_table
        };


        StpMgr stpmgr(&conf_db, &app_db, &state_db, tables);

        /* SubscriberStateTable reports changes after subscription, but it does
         * not replay records that were already present.  stpmgrd must rebuild
         * the complete protocol model after a container or daemon restart;
         * otherwise existing VLAN members never reach stpd and no port can
         * participate in STP.  Queue the current configuration and realized
         * VLAN membership before entering the select loop. */
        Table stp_global_snapshot(&conf_db, CFG_STP_GLOBAL_TABLE_NAME);
        Table stp_port_snapshot(&conf_db, CFG_STP_PORT_TABLE_NAME);
        Table stp_vlan_snapshot(&conf_db, CFG_STP_VLAN_TABLE_NAME);
        Table stp_vlan_port_snapshot(&conf_db, CFG_STP_VLAN_PORT_TABLE_NAME);
        Table lag_member_snapshot(&conf_db, CFG_LAG_MEMBER_TABLE_NAME);
        Table mst_global_snapshot(&conf_db, "STP_MST");
        Table mst_instance_snapshot(&conf_db, "STP_MST_INST");
        Table mst_port_snapshot(&conf_db, "STP_MST_PORT");
        Table state_vlan_member_snapshot(&state_db, STATE_VLAN_MEMBER_TABLE_NAME);

        stpmgr.addExistingData(&stp_global_snapshot);
        stpmgr.addExistingData(&stp_port_snapshot);
        stpmgr.addExistingData(&stp_vlan_snapshot);
        stpmgr.addExistingData(&stp_vlan_port_snapshot);
        stpmgr.addExistingData(&lag_member_snapshot);
        stpmgr.addExistingData(&mst_global_snapshot);
        stpmgr.addExistingData(&mst_instance_snapshot);
        stpmgr.addExistingData(&mst_port_snapshot);
        stpmgr.addExistingData(&state_vlan_member_snapshot);

        // Open a Unix Domain Socket with STPd for communication
        stpmgr.ipcInitStpd();
        stpmgr.isPortInitDone(&app_db);

        // Get max STP instances from state DB and send to stpd
        STP_INIT_READY_MSG msg;
        memset(&msg, 0, sizeof(STP_INIT_READY_MSG));
        msg.max_stp_instances = stpmgr.getStpMaxInstances();
        stpmgr.sendMsgStpd(STP_INIT_READY, sizeof(msg), (void *)&msg);

        // Get Base MAC
        Table table(&conf_db, "DEVICE_METADATA");
        std::vector<FieldValueTuple> ovalues;
        table.get("localhost", ovalues);
        auto it = std::find_if( ovalues.begin(), ovalues.end(), [](const FieldValueTuple& t){ return t.first == "mac";} );
        if ( it == ovalues.end() ) {
            throw runtime_error("couldn't find MAC address of the device from config DB");
        }
        stpmgr.macAddress = MacAddress(it->second);

        /* Snapshot rows are queued directly in each consumer's sync map and
         * therefore do not make SubscriberStateTable selectable.  Drain them
         * once here, after IPC and bridge identity are ready, rather than
         * waiting for a select timeout that continuous Redis activity can
         * postpone indefinitely. */
        stpmgr.doTask();

        vector<Orch *> cfgOrchList = {&stpmgr};

        Select s;
        for (Orch *o: cfgOrchList)
        {
            s.addSelectables(o->getSelectables());
        }

        while (true)
        {
            Selectable *sel;
            int ret;

            ret = s.select(&sel, SELECT_TIMEOUT);
            if (ret == Select::ERROR)
            {
                SWSS_LOG_NOTICE("Error: %s!", strerror(errno));
                continue;
            }
            if (ret == Select::TIMEOUT)
            {
                stpmgr.doTask();
                continue;
            }

            auto *c = (Executor *)sel;
            c->execute();
        }
    }
    catch (const exception &e)
    {
        SWSS_LOG_ERROR("Runtime error: %s", e.what());
    }

    return -1;
}
